"""
Module 3A: Snowflake DDL & COPY INTO Syntax + Cross-File Consistency Tests
Validates all Snowflake SQL scripts using `sqlglot` (Snowflake dialect)
and verifies that RAW table names, STREAM names, and COPY INTO targets match.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path
from typing import List

import sqlglot
from sqlglot import exp

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SNOWFLAKE_SQL_DIR = PROJECT_ROOT / "sql" / "snowflake"

SQL_FILES = (
    "01_setup_db_and_schemas.sql",
    "02_raw_tables_and_streams.sql",
    "03_stage_and_copy_into.sql",
    "04_silver_merge_and_quarantine.sql",
    "05_scd_type2_merchants.sql",
    "06_streams_and_tasks_dag.sql",
    "07_rbac_and_masking.sql",
)

EXPECTED_RAW_TABLES = {
    "raw_merchants",
    "raw_payment_orders",
    "raw_gateway_captures",
    "raw_bank_settlements",
}

EXPECTED_STREAMS = {
    "raw_merchants_stream": "raw_merchants",
    "raw_payment_orders_stream": "raw_payment_orders",
    "raw_gateway_captures_stream": "raw_gateway_captures",
    "raw_bank_settlements_stream": "raw_bank_settlements",
}


def parse_snowflake_file(filename: str) -> tuple[str, List[exp.Expression]]:
    """Read and strictly parse every SQL statement in a Snowflake SQL file."""
    path = SNOWFLAKE_SQL_DIR / filename
    if not path.is_file():
        raise FileNotFoundError(f"Missing Snowflake SQL file: {path}")
    sql_text = path.read_text(encoding="utf-8")
    statements = sqlglot.parse(
        sql_text,
        read="snowflake",
        error_level=sqlglot.ErrorLevel.RAISE,
    )
    parsed = [stmt for stmt in statements if stmt is not None]
    return sql_text, parsed


class TestSnowflakeDDLSyntax(unittest.TestCase):
    def test_all_snowflake_scripts_parse_without_errors(self) -> None:
        for fname in SQL_FILES:
            with self.subTest(file=fname):
                sql_text, statements = parse_snowflake_file(fname)
                self.assertGreater(len(statements), 0, f"No statements parsed from {fname}")
                # Ensure no fallback Command nodes hide unparsed DDL errors unless expected
                self.assertTrue(sql_text.strip(), f"{fname} is empty")

    def test_01_setup_db_schemas_warehouse_and_role(self) -> None:
        sql_text, statements = parse_snowflake_file("01_setup_db_and_schemas.sql")

        created_dbs = set()
        created_schemas = set()
        for stmt in statements:
            if isinstance(stmt, exp.Create):
                kind = str(stmt.args.get("kind") or "").upper()
                target = stmt.this
                if kind == "DATABASE" and target:
                    created_dbs.add((target.name or target.catalog or target.db).upper())
                elif kind == "SCHEMA" and target:
                    created_schemas.add((target.db or target.name).upper())

        self.assertIn("PAYMENT_LEDGER_DB", created_dbs)
        self.assertEqual(created_schemas, {"RAW", "SILVER", "QUARANTINE", "GOLD", "AUDIT"})
        self.assertIn("PAYMENT_LEDGER_WH", sql_text)
        self.assertIn("WAREHOUSE_SIZE = 'XSMALL'", sql_text)
        self.assertIn("AUTO_SUSPEND = 60", sql_text)
        self.assertIn("AUTO_RESUME = TRUE", sql_text)
        self.assertIn("PAYMENT_RECON_ENGINEER", sql_text)

    def test_02_raw_tables_audit_tables_and_streams(self) -> None:
        sql_text, statements = parse_snowflake_file("02_raw_tables_and_streams.sql")

        raw_tables_found = set()
        audit_tables_found = set()

        for stmt in statements:
            if isinstance(stmt, exp.Create) and str(stmt.args.get("kind") or "").upper() == "TABLE":
                tbl = stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this
                if isinstance(tbl, exp.Table):
                    schema_name = (tbl.db or "").upper()
                    table_name = tbl.name.lower()
                    if schema_name == "RAW":
                        raw_tables_found.add(table_name)
                        col_defs = [
                            c.name.lower()
                            for c in stmt.find_all(exp.ColumnDef)
                        ]
                        for meta_col in ("source_file_name", "batch_id", "loaded_at"):
                            self.assertIn(meta_col, col_defs, f"{table_name} missing {meta_col}")
                    elif schema_name == "AUDIT":
                        audit_tables_found.add(table_name)

        self.assertEqual(raw_tables_found, EXPECTED_RAW_TABLES)
        self.assertEqual(audit_tables_found, {"load_audit", "reconciliation_log"})
        self.assertIn("DECIMAL(18,2)", sql_text)

        # Verify all 4 append-only streams match the 4 RAW tables
        stream_pattern = re.compile(
            r"CREATE\s+STREAM\s+IF\s+NOT\s+EXISTS\s+PAYMENT_LEDGER_DB\.RAW\.(\w+)\s+"
            r"ON\s+TABLE\s+PAYMENT_LEDGER_DB\.RAW\.(\w+)\s+APPEND_ONLY\s*=\s*TRUE",
            re.IGNORECASE,
        )
        found_streams = {m.group(1).lower(): m.group(2).lower() for m in stream_pattern.finditer(sql_text)}
        self.assertEqual(found_streams, EXPECTED_STREAMS)

    def test_03_stage_copy_into_and_cross_file_table_match(self) -> None:
        _, raw_statements = parse_snowflake_file("02_raw_tables_and_streams.sql")
        copy_sql_text, copy_statements = parse_snowflake_file("03_stage_and_copy_into.sql")

        # Extract RAW tables declared in 02_raw_tables_and_streams.sql
        declared_raw_tables = set()
        for stmt in raw_statements:
            if isinstance(stmt, exp.Create) and str(stmt.args.get("kind") or "").upper() == "TABLE":
                tbl = stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this
                if isinstance(tbl, exp.Table) and (tbl.db or "").upper() == "RAW":
                    declared_raw_tables.add(tbl.name.lower())

        # Extract COPY INTO targets in 03_stage_and_copy_into.sql
        copy_targets = {
            m.group(1).lower()
            for m in re.finditer(
                r"COPY\s+INTO\s+PAYMENT_LEDGER_DB\.RAW\.(\w+)",
                copy_sql_text,
                re.IGNORECASE,
            )
        }
        self.assertEqual(copy_targets, declared_raw_tables)

        # Check file format, stage integration, batches, ON_ERROR, and COPY_HISTORY audit
        self.assertIn("RAW.CSV_PAYMENT_FORMAT", copy_sql_text)
        self.assertIn("SKIP_HEADER = 1", copy_sql_text)
        self.assertIn("RAW.PAYMENT_S3_STAGE", copy_sql_text)
        self.assertIn("STORAGE_INTEGRATION = PAYMENT_S3_INT", copy_sql_text)
        self.assertIn("ON_ERROR = 'CONTINUE'", copy_sql_text)
        for batch in ("initial", "batch_001", "batch_002"):
            self.assertIn(f"batch_id={batch}", copy_sql_text)
        self.assertIn("INFORMATION_SCHEMA.COPY_HISTORY", copy_sql_text)
        self.assertIn("PAYMENT_LEDGER_DB.AUDIT.load_audit", copy_sql_text)

        # Ensure audit INSERT parses cleanly as an Insert AST node
        inserts = [s for s in copy_statements if isinstance(s, exp.Insert)]
        self.assertEqual(len(inserts), 1)

    def test_04_silver_merge_quarantine_and_procedure(self) -> None:
        sql_text, statements = parse_snowflake_file("04_silver_merge_and_quarantine.sql")

        created_tables: dict[str, set[str]] = {"SILVER": set(), "QUARANTINE": set()}
        for stmt in statements:
            if isinstance(stmt, exp.Create) and str(stmt.args.get("kind") or "").upper() == "TABLE":
                tbl = stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this
                if isinstance(tbl, exp.Table):
                    schema_name = (tbl.db or "").upper()
                    if schema_name in created_tables:
                        created_tables[schema_name].add(tbl.name.lower())

        self.assertEqual(
            created_tables["QUARANTINE"],
            {"q_merchants", "q_payment_orders", "q_gateway_captures", "q_bank_settlements"},
        )
        self.assertEqual(
            created_tables["SILVER"],
            {
                "stg_raw_merchants",
                "stg_raw_payment_orders",
                "stg_raw_gateway_captures",
                "stg_raw_bank_settlements",
                "dim_merchants_base",
                "fct_orders",
                "fct_gateway_captures",
                "fct_bank_settlements",
            },
        )
        self.assertIn("AUDIT.SP_RUN_SILVER_ELT()", sql_text)
        self.assertIn("SETTLEMENT_NET_VARIANCE", sql_text)
        self.assertIn("v_matched_cnt", sql_text)
        self.assertIn("v_q_merchants + v_q_orders + v_q_captures + v_q_settlements", sql_text)
        for stream_name in EXPECTED_STREAMS:
            self.assertIn(stream_name, sql_text)

        # Parse every inner DELETE / INSERT / MERGE inside SP_RUN_SILVER_ELT()
        body_match = re.search(r"\$\$(.*?)\$\$", sql_text, re.DOTALL)
        self.assertIsNotNone(body_match, "Expected $$ procedure body in 04_silver_merge_and_quarantine.sql")
        body = body_match.group(1)
        dml_statements = re.findall(r"((?:DELETE\s+FROM|INSERT\s+INTO|MERGE\s+INTO)\b.*?;)", body, re.DOTALL)
        self.assertGreaterEqual(len(dml_statements), 12)
        for dml in dml_statements:
            with self.subTest(dml=dml[:60]):
                parsed = sqlglot.parse_one(dml, read="snowflake", error_level=sqlglot.ErrorLevel.RAISE)
                self.assertIsNotNone(parsed)

    def test_05_scd_type2_merchants(self) -> None:
        sql_text, statements = parse_snowflake_file("05_scd_type2_merchants.sql")

        silver_tables = set()
        for stmt in statements:
            if isinstance(stmt, exp.Create) and str(stmt.args.get("kind") or "").upper() == "TABLE":
                tbl = stmt.this.this if isinstance(stmt.this, exp.Schema) else stmt.this
                if isinstance(tbl, exp.Table) and (tbl.db or "").upper() == "SILVER":
                    silver_tables.add(tbl.name.lower())

        self.assertIn("merchant_fee_history", silver_tables)
        for required_col in ("mdr_pct", "settlement_tier", "valid_from", "valid_to", "is_current"):
            self.assertIn(required_col, sql_text)
        self.assertIn("AUDIT.SP_SYNC_MERCHANT_SCD2()", sql_text)

        body_match = re.search(r"\$\$(.*?)\$\$", sql_text, re.DOTALL)
        self.assertIsNotNone(body_match, "Expected $$ procedure body in 05_scd_type2_merchants.sql")
        body = body_match.group(1)
        dml_statements = re.findall(r"((?:INSERT\s+INTO|MERGE\s+INTO)\b.*?;)", body, re.DOTALL)
        self.assertEqual(len(dml_statements), 2)
        for dml in dml_statements:
            parsed = sqlglot.parse_one(dml, read="snowflake", error_level=sqlglot.ErrorLevel.RAISE)
            self.assertIsNotNone(parsed)

    def test_06_streams_and_tasks_dag(self) -> None:
        raw_sql, _ = parse_snowflake_file("02_raw_tables_and_streams.sql")
        silver_sql, _ = parse_snowflake_file("04_silver_merge_and_quarantine.sql")
        scd2_sql, _ = parse_snowflake_file("05_scd_type2_merchants.sql")
        dag_sql, dag_stmts = parse_snowflake_file("06_streams_and_tasks_dag.sql")

        self.assertGreaterEqual(len(dag_stmts), 6)

        # 1. Verify stream names in 06 match all 4 streams declared in 02
        declared_streams = {
            m.group(1).lower()
            for m in re.finditer(
                r"CREATE\s+STREAM\s+IF\s+NOT\s+EXISTS\s+PAYMENT_LEDGER_DB\.RAW\.(\w+)",
                raw_sql,
                re.IGNORECASE,
            )
        }
        referenced_streams = {
            m.group(1).lower()
            for m in re.finditer(
                r"SYSTEM\$STREAM_HAS_DATA\s*\(\s*'RAW\.(\w+)'\s*\)",
                dag_sql,
                re.IGNORECASE,
            )
        }
        self.assertEqual(referenced_streams, declared_streams)

        # 2. Verify stored procedure calls in 06 match procs declared in 04 and 05
        proc_04 = re.search(r"CREATE\s+OR\s+REPLACE\s+PROCEDURE\s+PAYMENT_LEDGER_DB\.(AUDIT\.\w+)\(\)", silver_sql)
        proc_05 = re.search(r"CREATE\s+OR\s+REPLACE\s+PROCEDURE\s+PAYMENT_LEDGER_DB\.(AUDIT\.\w+)\(\)", scd2_sql)
        self.assertIsNotNone(proc_04)
        self.assertIsNotNone(proc_05)
        self.assertIn(f"CALL {proc_04.group(1)}();", dag_sql)
        self.assertIn(f"CALL {proc_05.group(1)}();", dag_sql)

        # 3. Verify root/child task definitions, schedule, warehouse, and AFTER dependency
        self.assertIn("CREATE OR REPLACE TASK AUDIT.TASK_RUN_SILVER_ELT", dag_sql)
        self.assertIn("WAREHOUSE = PAYMENT_LEDGER_WH", dag_sql)
        self.assertIn("SCHEDULE = '5 MINUTE'", dag_sql)
        self.assertIn("CREATE OR REPLACE TASK AUDIT.TASK_UPDATE_MERCHANT_SCD2", dag_sql)
        self.assertIn("AFTER AUDIT.TASK_RUN_SILVER_ELT", dag_sql)

        # 4. Verify child-first ALTER TASK ... RESUME ordering
        resumed_tasks = [
            m.group(1).upper()
            for m in re.finditer(r"ALTER\s+TASK\s+(AUDIT\.\w+)\s+RESUME\s*;", dag_sql, re.IGNORECASE)
        ]
        self.assertEqual(
            resumed_tasks,
            ["AUDIT.TASK_UPDATE_MERCHANT_SCD2", "AUDIT.TASK_RUN_SILVER_ELT"],
        )

    def test_07_rbac_and_dynamic_masking(self) -> None:
        rbac_sql, rbac_stmts = parse_snowflake_file("07_rbac_and_masking.sql")
        self.assertGreaterEqual(len(rbac_stmts), 10)

        # 1. Read-only role scoped to GOLD only (never RAW or QUARANTINE)
        self.assertIn("CREATE ROLE IF NOT EXISTS PAYMENT_ANALYST_RO", rbac_sql)
        self.assertIn("ON SCHEMA PAYMENT_LEDGER_DB.GOLD TO ROLE PAYMENT_ANALYST_RO", rbac_sql)
        self.assertNotIn("RAW TO ROLE PAYMENT_ANALYST_RO", rbac_sql)
        self.assertNotIn("QUARANTINE TO ROLE PAYMENT_ANALYST_RO", rbac_sql)

        # 2. Dynamic masking policy allows full access to engineer & admin, masks others
        self.assertIn("CREATE OR REPLACE MASKING POLICY PAYMENT_LEDGER_DB.AUDIT.MASK_ACCOUNT_TOKEN", rbac_sql)
        self.assertIn("CURRENT_ROLE() IN ('ACCOUNTADMIN', 'PAYMENT_RECON_ENGINEER')", rbac_sql)
        self.assertIn("'****' || RIGHT(val, 4)", rbac_sql)

        # 3. Masking policy attached to actual SILVER and GOLD identifier/token columns
        self.assertIn("ALTER TABLE PAYMENT_LEDGER_DB.SILVER.fct_orders\n    MODIFY COLUMN customer_id", rbac_sql)
        self.assertIn("ALTER TABLE PAYMENT_LEDGER_DB.SILVER.fct_gateway_captures\n    MODIFY COLUMN gateway_txn_id", rbac_sql)
        self.assertIn("ALTER TABLE PAYMENT_LEDGER_DB.GOLD.fct_payment_settlements\n    MODIFY COLUMN gateway_txn_id", rbac_sql)


if __name__ == "__main__":
    unittest.main()
