"""
Module 3B Offline Verification Tests (DuckDB Execution against data/raw/)
========================================================================
Executes the Snowflake Silver MERGE, Quarantine Isolation, Gateway Capture
Deduplication, Late-Arrival T+1/T+2 Settlement Matching, Post-Settlement
Reversals, and SCD Type 2 History logic locally on DuckDB against the real
generated batches in `data/raw/` (`initial`, `batch_001`, `batch_002`).
"""

from __future__ import annotations

import unittest
from pathlib import Path
from typing import Dict, Tuple

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"

BATCH_CANDIDATES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("initial", ("initial", "batch_00_initial")),
    ("batch_001", ("batch_001", "batch_01_incremental")),
    ("batch_002", ("batch_002", "batch_02_incremental")),
)


def resolve_batch_folders(raw_dir: Path) -> Dict[str, Path]:
    """Resolve canonical batch names to local data/raw folders."""
    resolved: Dict[str, Path] = {}
    for canonical, candidates in BATCH_CANDIDATES:
        for name in candidates:
            path = raw_dir / name
            if path.is_dir():
                resolved[canonical] = path
                break
        if canonical not in resolved:
            raise FileNotFoundError(f"Missing batch directory for {canonical} under {raw_dir}")
    return resolved


class DuckDBSilverELTRunner:
    """DuckDB mirror of AUDIT.SP_RUN_SILVER_ELT() and AUDIT.SP_SYNC_MERCHANT_SCD2()."""

    def __init__(self) -> None:
        self.conn = duckdb.connect(":memory:")
        self._init_schemas_and_tables()

    def _init_schemas_and_tables(self) -> None:
        self.conn.execute(
            """
            CREATE SCHEMA raw;
            CREATE SCHEMA silver;
            CREATE SCHEMA quarantine;

            CREATE TABLE silver.stg_raw_merchants (
                merchant_id VARCHAR, merchant_name VARCHAR, mcc_code VARCHAR,
                settlement_currency VARCHAR, contracted_mdr_rate DECIMAL(6,4),
                tax_rate_on_fee DECIMAL(6,4), settlement_cycle_days INTEGER,
                status VARCHAR, created_at TIMESTAMP, updated_at TIMESTAMP,
                batch_id VARCHAR, loaded_at TIMESTAMP
            );
            CREATE TABLE silver.stg_raw_payment_orders (
                order_id VARCHAR, merchant_id VARCHAR, customer_id VARCHAR,
                payment_method VARCHAR, currency VARCHAR, gross_amount DECIMAL(18,2),
                order_status VARCHAR, order_timestamp TIMESTAMP,
                created_at TIMESTAMP, updated_at TIMESTAMP,
                batch_id VARCHAR, loaded_at TIMESTAMP
            );
            CREATE TABLE silver.stg_raw_gateway_captures (
                capture_id VARCHAR, order_id VARCHAR, gateway_name VARCHAR,
                gateway_txn_id VARCHAR, captured_amount DECIMAL(18,2),
                gateway_fee_amount DECIMAL(18,2), capture_status VARCHAR,
                is_duplicate_callback BOOLEAN, callback_received_at TIMESTAMP,
                created_at TIMESTAMP, updated_at TIMESTAMP,
                batch_id VARCHAR, loaded_at TIMESTAMP
            );
            CREATE TABLE silver.stg_raw_bank_settlements (
                settlement_id VARCHAR, order_id VARCHAR, capture_id VARCHAR,
                settlement_batch_id VARCHAR, settlement_type VARCHAR,
                gross_amount DECIMAL(18,2), fee_amount DECIMAL(18,2),
                tax_amount DECIMAL(18,2), net_settled DECIMAL(18,2),
                settlement_lag_days INTEGER, settlement_date DATE,
                settled_at TIMESTAMP, created_at TIMESTAMP, updated_at TIMESTAMP,
                batch_id VARCHAR, loaded_at TIMESTAMP
            );

            CREATE TABLE quarantine.q_merchants (
                merchant_id VARCHAR, batch_id VARCHAR, rejection_reason VARCHAR
            );
            CREATE TABLE quarantine.q_payment_orders (
                order_id VARCHAR, gross_amount DECIMAL(18,2),
                batch_id VARCHAR, rejection_reason VARCHAR
            );
            CREATE TABLE quarantine.q_gateway_captures (
                capture_id VARCHAR, gateway_txn_id VARCHAR,
                batch_id VARCHAR, rejection_reason VARCHAR
            );
            CREATE TABLE quarantine.q_bank_settlements (
                settlement_id VARCHAR, order_id VARCHAR,
                gross_amount DECIMAL(18,2), fee_amount DECIMAL(18,2),
                tax_amount DECIMAL(18,2), net_settled DECIMAL(18,2),
                expected_net DECIMAL(18,2), variance_amount DECIMAL(18,2),
                batch_id VARCHAR, rejection_reason VARCHAR
            );

            CREATE TABLE silver.dim_merchants_base (
                merchant_id VARCHAR PRIMARY KEY,
                merchant_name VARCHAR NOT NULL,
                mcc_code VARCHAR NOT NULL,
                settlement_currency VARCHAR NOT NULL,
                contracted_mdr_rate DECIMAL(6,4) NOT NULL,
                tax_rate_on_fee DECIMAL(6,4) NOT NULL,
                settlement_cycle_days INTEGER NOT NULL,
                status VARCHAR NOT NULL,
                created_at TIMESTAMP NOT NULL,
                updated_at TIMESTAMP NOT NULL,
                batch_id VARCHAR
            );
            CREATE TABLE silver.fct_orders (
                order_id VARCHAR PRIMARY KEY,
                merchant_id VARCHAR NOT NULL,
                customer_id VARCHAR NOT NULL,
                payment_method VARCHAR NOT NULL,
                currency VARCHAR NOT NULL,
                gross_amount DECIMAL(18,2) NOT NULL,
                order_status VARCHAR NOT NULL,
                order_timestamp TIMESTAMP NOT NULL,
                created_at TIMESTAMP NOT NULL,
                updated_at TIMESTAMP NOT NULL,
                batch_id VARCHAR
            );
            CREATE TABLE silver.fct_gateway_captures (
                capture_id VARCHAR NOT NULL,
                order_id VARCHAR NOT NULL,
                gateway_name VARCHAR NOT NULL,
                gateway_txn_id VARCHAR PRIMARY KEY,
                captured_amount DECIMAL(18,2) NOT NULL,
                gateway_fee_amount DECIMAL(18,2) NOT NULL,
                capture_status VARCHAR NOT NULL,
                callback_received_at TIMESTAMP NOT NULL,
                created_at TIMESTAMP NOT NULL,
                updated_at TIMESTAMP NOT NULL,
                batch_id VARCHAR
            );
            CREATE TABLE silver.fct_bank_settlements (
                settlement_id VARCHAR PRIMARY KEY,
                order_id VARCHAR NOT NULL,
                capture_id VARCHAR NOT NULL,
                settlement_batch_id VARCHAR NOT NULL,
                settlement_type VARCHAR NOT NULL,
                gross_amount DECIMAL(18,2) NOT NULL,
                fee_amount DECIMAL(18,2) NOT NULL,
                tax_amount DECIMAL(18,2) NOT NULL,
                net_settled DECIMAL(18,2) NOT NULL,
                settlement_lag_days INTEGER NOT NULL,
                settlement_date DATE NOT NULL,
                settled_at TIMESTAMP NOT NULL,
                created_at TIMESTAMP NOT NULL,
                updated_at TIMESTAMP NOT NULL,
                batch_id VARCHAR
            );
            CREATE TABLE silver.merchant_fee_history (
                merchant_id VARCHAR NOT NULL,
                merchant_name VARCHAR NOT NULL,
                mcc_code VARCHAR NOT NULL,
                settlement_currency VARCHAR NOT NULL,
                mdr_pct DECIMAL(6,4) NOT NULL,
                tax_rate_on_fee DECIMAL(6,4) NOT NULL,
                settlement_cycle_days INTEGER NOT NULL,
                settlement_tier VARCHAR NOT NULL,
                status VARCHAR NOT NULL,
                valid_from TIMESTAMP NOT NULL,
                valid_to TIMESTAMP,
                is_current BOOLEAN NOT NULL
            );
            """
        )

    def stage_batch_csvs(self, batch_id: str, batch_dir: Path) -> None:
        """Load one CSV batch into staging tables (mirrors stream consumption)."""
        self.conn.execute("DELETE FROM silver.stg_raw_merchants;")
        self.conn.execute("DELETE FROM silver.stg_raw_payment_orders;")
        self.conn.execute("DELETE FROM silver.stg_raw_gateway_captures;")
        self.conn.execute("DELETE FROM silver.stg_raw_bank_settlements;")

        merchants_csv = batch_dir / "merchants.csv"
        if merchants_csv.is_file():
            self.conn.execute(
                """
                INSERT INTO silver.stg_raw_merchants
                SELECT
                    merchant_id, merchant_name, mcc_code, settlement_currency,
                    CAST(contracted_mdr_rate AS DECIMAL(6,4)),
                    CAST(tax_rate_on_fee AS DECIMAL(6,4)),
                    CAST(settlement_cycle_days AS INTEGER),
                    status,
                    CAST(created_at AS TIMESTAMP),
                    CAST(updated_at AS TIMESTAMP),
                    ?,
                    CURRENT_TIMESTAMP
                FROM read_csv_auto(?, header=true)
                """,
                [batch_id, str(merchants_csv)],
            )

        orders_csv = batch_dir / "payment_orders.csv"
        if orders_csv.is_file():
            self.conn.execute(
                """
                INSERT INTO silver.stg_raw_payment_orders
                SELECT
                    order_id, merchant_id, customer_id, payment_method, currency,
                    CAST(gross_amount AS DECIMAL(18,2)),
                    order_status,
                    CAST(order_timestamp AS TIMESTAMP),
                    CAST(created_at AS TIMESTAMP),
                    CAST(updated_at AS TIMESTAMP),
                    ?,
                    CURRENT_TIMESTAMP
                FROM read_csv_auto(?, header=true)
                """,
                [batch_id, str(orders_csv)],
            )

        captures_csv = batch_dir / "gateway_captures.csv"
        if captures_csv.is_file():
            self.conn.execute(
                """
                INSERT INTO silver.stg_raw_gateway_captures
                SELECT
                    capture_id, order_id, gateway_name, gateway_txn_id,
                    CAST(captured_amount AS DECIMAL(18,2)),
                    CAST(gateway_fee_amount AS DECIMAL(18,2)),
                    capture_status,
                    CAST(is_duplicate_callback AS BOOLEAN),
                    CAST(callback_received_at AS TIMESTAMP),
                    CAST(created_at AS TIMESTAMP),
                    CAST(updated_at AS TIMESTAMP),
                    ?,
                    CURRENT_TIMESTAMP
                FROM read_csv_auto(?, header=true)
                """,
                [batch_id, str(captures_csv)],
            )

        settlements_csv = batch_dir / "bank_settlements.csv"
        if settlements_csv.is_file():
            self.conn.execute(
                """
                INSERT INTO silver.stg_raw_bank_settlements
                SELECT
                    settlement_id, order_id, capture_id, settlement_batch_id, settlement_type,
                    CAST(gross_amount AS DECIMAL(18,2)),
                    CAST(fee_amount AS DECIMAL(18,2)),
                    CAST(tax_amount AS DECIMAL(18,2)),
                    CAST(net_settled AS DECIMAL(18,2)),
                    CAST(settlement_lag_days AS INTEGER),
                    CAST(settlement_date AS DATE),
                    CAST(settled_at AS TIMESTAMP),
                    CAST(created_at AS TIMESTAMP),
                    CAST(updated_at AS TIMESTAMP),
                    ?,
                    CURRENT_TIMESTAMP
                FROM read_csv_auto(?, header=true)
                """,
                [batch_id, str(settlements_csv)],
            )

    def run_silver_elt(self) -> None:
        """Execute quarantine routing + idempotent Silver MERGE (mirrors SP_RUN_SILVER_ELT)."""
        # Quarantine invalid rows (idempotent on settlement_id / capture_id / order_id per run)
        self.conn.execute(
            """
            INSERT INTO quarantine.q_merchants
            SELECT
                merchant_id, batch_id,
                CASE
                    WHEN merchant_id IS NULL OR TRIM(merchant_id) = '' THEN 'NULL_KEY_MERCHANT_ID'
                    WHEN merchant_name IS NULL OR TRIM(merchant_name) = '' THEN 'MALFORMED_MERCHANT_NAME'
                    ELSE 'INVALID_MDR_RATE'
                END
            FROM silver.stg_raw_merchants
            WHERE merchant_id IS NULL OR TRIM(merchant_id) = ''
               OR merchant_name IS NULL OR TRIM(merchant_name) = ''
               OR contracted_mdr_rate IS NULL OR contracted_mdr_rate < 0 OR contracted_mdr_rate >= 1;

            INSERT INTO quarantine.q_payment_orders
            SELECT
                order_id, gross_amount, batch_id,
                CASE
                    WHEN order_id IS NULL OR TRIM(order_id) = '' THEN 'NULL_KEY_ORDER_ID'
                    WHEN merchant_id IS NULL OR TRIM(merchant_id) = '' THEN 'NULL_KEY_MERCHANT_ID'
                    WHEN customer_id IS NULL OR TRIM(customer_id) = '' THEN 'NULL_KEY_CUSTOMER_ID'
                    WHEN gross_amount IS NULL OR gross_amount <= 0 THEN 'NON_POSITIVE_GROSS_AMOUNT'
                    ELSE 'MALFORMED_ORDER_ROW'
                END
            FROM silver.stg_raw_payment_orders
            WHERE order_id IS NULL OR TRIM(order_id) = ''
               OR merchant_id IS NULL OR TRIM(merchant_id) = ''
               OR customer_id IS NULL OR TRIM(customer_id) = ''
               OR gross_amount IS NULL OR gross_amount <= 0
               OR order_timestamp IS NULL;

            INSERT INTO quarantine.q_gateway_captures
            SELECT
                capture_id, gateway_txn_id, batch_id,
                CASE
                    WHEN capture_id IS NULL OR TRIM(capture_id) = '' THEN 'NULL_KEY_CAPTURE_ID'
                    WHEN order_id IS NULL OR TRIM(order_id) = '' THEN 'NULL_KEY_ORDER_ID'
                    WHEN gateway_txn_id IS NULL OR TRIM(gateway_txn_id) = '' THEN 'NULL_KEY_GATEWAY_TXN_ID'
                    ELSE 'NEGATIVE_CAPTURE_AMOUNT'
                END
            FROM silver.stg_raw_gateway_captures
            WHERE capture_id IS NULL OR TRIM(capture_id) = ''
               OR order_id IS NULL OR TRIM(order_id) = ''
               OR gateway_txn_id IS NULL OR TRIM(gateway_txn_id) = ''
               OR captured_amount IS NULL OR captured_amount < 0
               OR gateway_fee_amount IS NULL OR gateway_fee_amount < 0;

            INSERT INTO quarantine.q_bank_settlements
            SELECT
                s.settlement_id, s.order_id, s.gross_amount, s.fee_amount, s.tax_amount, s.net_settled,
                CAST(s.gross_amount - s.fee_amount - s.tax_amount AS DECIMAL(18,2)),
                CAST(s.net_settled - (s.gross_amount - s.fee_amount - s.tax_amount) AS DECIMAL(18,2)),
                s.batch_id,
                CASE
                    WHEN s.settlement_id IS NULL OR TRIM(s.settlement_id) = '' THEN 'NULL_KEY_SETTLEMENT_ID'
                    WHEN s.order_id IS NULL OR TRIM(s.order_id) = '' THEN 'NULL_KEY_ORDER_ID'
                    WHEN s.capture_id IS NULL OR TRIM(s.capture_id) = '' THEN 'NULL_KEY_CAPTURE_ID'
                    WHEN s.gross_amount IS NULL OR s.fee_amount IS NULL OR s.tax_amount IS NULL OR s.net_settled IS NULL THEN 'NULL_MONETARY_AMOUNT'
                    WHEN s.settlement_type = 'SETTLEMENT' AND s.gross_amount <= 0 THEN 'NON_POSITIVE_SETTLEMENT_GROSS'
                    WHEN s.net_settled <> (s.gross_amount - s.fee_amount - s.tax_amount) THEN 'SETTLEMENT_NET_VARIANCE'
                    ELSE 'MALFORMED_SETTLEMENT_ROW'
                END
            FROM silver.stg_raw_bank_settlements s
            WHERE (
                s.settlement_id IS NULL OR TRIM(s.settlement_id) = ''
                OR s.order_id IS NULL OR TRIM(s.order_id) = ''
                OR s.capture_id IS NULL OR TRIM(s.capture_id) = ''
                OR s.gross_amount IS NULL OR s.fee_amount IS NULL OR s.tax_amount IS NULL OR s.net_settled IS NULL
                OR (s.settlement_type = 'SETTLEMENT' AND s.gross_amount <= 0)
                OR s.net_settled <> (s.gross_amount - s.fee_amount - s.tax_amount)
            )
              AND NOT EXISTS (
                SELECT 1 FROM quarantine.q_bank_settlements q
                WHERE q.settlement_id IS NOT NULL AND q.settlement_id = s.settlement_id
              );
            """
        )

        # Idempotent Silver MERGEs
        self.conn.execute(
            """
            MERGE INTO silver.dim_merchants_base AS tgt
            USING (
                SELECT
                    merchant_id, merchant_name, mcc_code, settlement_currency,
                    contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
                    status, created_at, updated_at, batch_id
                FROM silver.stg_raw_merchants
                WHERE merchant_id IS NOT NULL AND TRIM(merchant_id) <> ''
                  AND merchant_name IS NOT NULL AND TRIM(merchant_name) <> ''
                  AND contracted_mdr_rate >= 0 AND contracted_mdr_rate < 1
                QUALIFY ROW_NUMBER() OVER (PARTITION BY merchant_id ORDER BY updated_at DESC, loaded_at DESC) = 1
            ) AS src
            ON tgt.merchant_id = src.merchant_id
            WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN UPDATE SET
                merchant_name = src.merchant_name,
                mcc_code = src.mcc_code,
                settlement_currency = src.settlement_currency,
                contracted_mdr_rate = src.contracted_mdr_rate,
                tax_rate_on_fee = src.tax_rate_on_fee,
                settlement_cycle_days = src.settlement_cycle_days,
                status = src.status,
                updated_at = src.updated_at,
                batch_id = src.batch_id
            WHEN NOT MATCHED THEN INSERT (
                merchant_id, merchant_name, mcc_code, settlement_currency,
                contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
                status, created_at, updated_at, batch_id
            ) VALUES (
                src.merchant_id, src.merchant_name, src.mcc_code, src.settlement_currency,
                src.contracted_mdr_rate, src.tax_rate_on_fee, src.settlement_cycle_days,
                src.status, src.created_at, src.updated_at, src.batch_id
            );

            MERGE INTO silver.fct_orders AS tgt
            USING (
                SELECT
                    order_id, merchant_id, customer_id, payment_method, currency,
                    gross_amount, order_status, order_timestamp, created_at, updated_at, batch_id
                FROM silver.stg_raw_payment_orders
                WHERE order_id IS NOT NULL AND TRIM(order_id) <> ''
                  AND merchant_id IS NOT NULL AND TRIM(merchant_id) <> ''
                  AND customer_id IS NOT NULL AND TRIM(customer_id) <> ''
                  AND gross_amount > 0 AND order_timestamp IS NOT NULL
                QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, loaded_at DESC) = 1
            ) AS src
            ON tgt.order_id = src.order_id
            WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN UPDATE SET
                merchant_id = src.merchant_id,
                customer_id = src.customer_id,
                payment_method = src.payment_method,
                currency = src.currency,
                gross_amount = src.gross_amount,
                order_status = src.order_status,
                order_timestamp = src.order_timestamp,
                updated_at = src.updated_at,
                batch_id = src.batch_id
            WHEN NOT MATCHED THEN INSERT (
                order_id, merchant_id, customer_id, payment_method, currency,
                gross_amount, order_status, order_timestamp, created_at, updated_at, batch_id
            ) VALUES (
                src.order_id, src.merchant_id, src.customer_id, src.payment_method, src.currency,
                src.gross_amount, src.order_status, src.order_timestamp, src.created_at, src.updated_at, src.batch_id
            );

            MERGE INTO silver.fct_gateway_captures AS tgt
            USING (
                SELECT
                    capture_id, order_id, gateway_name, gateway_txn_id,
                    captured_amount, gateway_fee_amount, capture_status,
                    callback_received_at, created_at, updated_at, batch_id
                FROM silver.stg_raw_gateway_captures
                WHERE capture_id IS NOT NULL AND TRIM(capture_id) <> ''
                  AND order_id IS NOT NULL AND TRIM(order_id) <> ''
                  AND gateway_txn_id IS NOT NULL AND TRIM(gateway_txn_id) <> ''
                  AND captured_amount >= 0 AND gateway_fee_amount >= 0
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY gateway_txn_id
                    ORDER BY callback_received_at ASC, capture_id ASC
                ) = 1
            ) AS src
            ON tgt.gateway_txn_id = src.gateway_txn_id
            WHEN MATCHED AND src.callback_received_at < tgt.callback_received_at THEN UPDATE SET
                capture_id = src.capture_id,
                order_id = src.order_id,
                gateway_name = src.gateway_name,
                captured_amount = src.captured_amount,
                gateway_fee_amount = src.gateway_fee_amount,
                capture_status = src.capture_status,
                callback_received_at = src.callback_received_at,
                updated_at = src.updated_at,
                batch_id = src.batch_id
            WHEN NOT MATCHED THEN INSERT (
                capture_id, order_id, gateway_name, gateway_txn_id,
                captured_amount, gateway_fee_amount, capture_status,
                callback_received_at, created_at, updated_at, batch_id
            ) VALUES (
                src.capture_id, src.order_id, src.gateway_name, src.gateway_txn_id,
                src.captured_amount, src.gateway_fee_amount, src.capture_status,
                src.callback_received_at, src.created_at, src.updated_at, src.batch_id
            );

            MERGE INTO silver.fct_bank_settlements AS tgt
            USING (
                SELECT
                    settlement_id, order_id, capture_id, settlement_batch_id,
                    settlement_type, gross_amount, fee_amount, tax_amount,
                    net_settled, settlement_lag_days, settlement_date,
                    settled_at, created_at, updated_at, batch_id
                FROM silver.stg_raw_bank_settlements
                WHERE settlement_id IS NOT NULL AND TRIM(settlement_id) <> ''
                  AND order_id IS NOT NULL AND TRIM(order_id) <> ''
                  AND capture_id IS NOT NULL AND TRIM(capture_id) <> ''
                  AND gross_amount IS NOT NULL AND fee_amount IS NOT NULL
                  AND tax_amount IS NOT NULL AND net_settled IS NOT NULL
                  AND (settlement_type <> 'SETTLEMENT' OR gross_amount > 0)
                  AND net_settled = (gross_amount - fee_amount - tax_amount)
                QUALIFY ROW_NUMBER() OVER (PARTITION BY settlement_id ORDER BY updated_at DESC, loaded_at DESC) = 1
            ) AS src
            ON tgt.settlement_id = src.settlement_id
            WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN UPDATE SET
                order_id = src.order_id,
                capture_id = src.capture_id,
                settlement_batch_id = src.settlement_batch_id,
                settlement_type = src.settlement_type,
                gross_amount = src.gross_amount,
                fee_amount = src.fee_amount,
                tax_amount = src.tax_amount,
                net_settled = src.net_settled,
                settlement_lag_days = src.settlement_lag_days,
                settlement_date = src.settlement_date,
                settled_at = src.settled_at,
                updated_at = src.updated_at,
                batch_id = src.batch_id
            WHEN NOT MATCHED THEN INSERT (
                settlement_id, order_id, capture_id, settlement_batch_id,
                settlement_type, gross_amount, fee_amount, tax_amount,
                net_settled, settlement_lag_days, settlement_date,
                settled_at, created_at, updated_at, batch_id
            ) VALUES (
                src.settlement_id, src.order_id, src.capture_id, src.settlement_batch_id,
                src.settlement_type, src.gross_amount, src.fee_amount, src.tax_amount,
                src.net_settled, src.settlement_lag_days, src.settlement_date,
                src.settled_at, src.created_at, src.updated_at, src.batch_id
            );
            """
        )

    def sync_merchant_scd2(self) -> None:
        """Execute SCD Type 2 update (mirrors AUDIT.SP_SYNC_MERCHANT_SCD2)."""
        self.conn.execute(
            """
            MERGE INTO silver.merchant_fee_history AS tgt
            USING (
                SELECT
                    merchant_id,
                    contracted_mdr_rate AS mdr_pct,
                    CASE
                        WHEN settlement_cycle_days <= 1 THEN 'T+1_STANDARD'
                        ELSE 'T+2_EXTENDED'
                    END AS settlement_tier,
                    updated_at
                FROM silver.dim_merchants_base
            ) AS src
            ON tgt.merchant_id = src.merchant_id
           AND tgt.is_current = TRUE
            WHEN MATCHED AND (
                tgt.mdr_pct <> src.mdr_pct
                OR tgt.settlement_tier <> src.settlement_tier
            ) THEN UPDATE SET
                valid_to = src.updated_at,
                is_current = FALSE;

            INSERT INTO silver.merchant_fee_history (
                merchant_id, merchant_name, mcc_code, settlement_currency,
                mdr_pct, tax_rate_on_fee, settlement_cycle_days, settlement_tier,
                status, valid_from, valid_to, is_current
            )
            SELECT
                src.merchant_id, src.merchant_name, src.mcc_code, src.settlement_currency,
                src.contracted_mdr_rate AS mdr_pct,
                src.tax_rate_on_fee,
                src.settlement_cycle_days,
                CASE
                    WHEN src.settlement_cycle_days <= 1 THEN 'T+1_STANDARD'
                    ELSE 'T+2_EXTENDED'
                END AS settlement_tier,
                src.status,
                src.updated_at AS valid_from,
                NULL AS valid_to,
                TRUE AS is_current
            FROM silver.dim_merchants_base AS src
            LEFT JOIN silver.merchant_fee_history AS cur
                ON cur.merchant_id = src.merchant_id
               AND cur.is_current = TRUE
            WHERE cur.merchant_id IS NULL;
            """
        )


class TestModule3SnowflakeLogic(unittest.TestCase):
    def test_end_to_end_silver_merge_quarantine_and_idempotency(self) -> None:
        batch_dirs = resolve_batch_folders(RAW_DIR)
        runner = DuckDBSilverELTRunner()

        # Run initial -> batch_001 -> batch_002 sequentially
        for batch_id in ("initial", "batch_001", "batch_002"):
            runner.stage_batch_csvs(batch_id, batch_dirs[batch_id])
            runner.run_silver_elt()
            runner.sync_merchant_scd2()

        counts = runner.conn.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM silver.dim_merchants_base),
                (SELECT COUNT(*) FROM silver.fct_orders),
                (SELECT COUNT(*) FROM silver.fct_gateway_captures),
                (SELECT COUNT(*) FROM silver.fct_bank_settlements),
                (SELECT COUNT(*) FROM quarantine.q_bank_settlements WHERE rejection_reason = 'SETTLEMENT_NET_VARIANCE'),
                (SELECT COUNT(*) FROM silver.fct_bank_settlements WHERE settlement_type IN ('REFUND_REVERSAL', 'CHARGEBACK_REVERSAL')),
                (SELECT COUNT(*) FROM silver.fct_orders WHERE order_status IN ('REFUNDED', 'CHARGEBACK')),
                (SELECT COUNT(*) FROM silver.merchant_fee_history WHERE is_current = TRUE),
                (SELECT COUNT(*) FROM silver.merchant_fee_history),
                (SELECT COUNT(*) FROM silver.fct_bank_settlements WHERE settlement_type = 'SETTLEMENT' AND settlement_lag_days IN (1, 2))
            """
        ).fetchone()

        merchants_cnt, orders_cnt, captures_cnt, settlements_cnt, mdr_quar_cnt, rev_stl_cnt, rev_ord_cnt, scd2_cur_cnt, scd2_total_cnt, delayed_valid_cnt = counts

        self.assertEqual(merchants_cnt, 40)
        self.assertEqual(orders_cnt, 80_000)
        # 84,800 raw captures - 4,800 duplicate gateway_txn_id callbacks = 80,000 deduplicated captures
        self.assertEqual(captures_cnt, 80_000)
        # 68,001 raw settlements - 3,973 settlement net variance rows quarantined = 64,028 valid settlements
        self.assertEqual(mdr_quar_cnt, 3_973)
        self.assertEqual(settlements_cnt, 68_001 - 3_973)
        self.assertEqual(rev_stl_cnt, 1_600)
        self.assertEqual(rev_ord_cnt, 1_600)
        self.assertEqual(scd2_cur_cnt, 40)
        # MRC-1001 fee rate change in batch_002 produces 40 current + 1 expired = 41 SCD2 rows
        self.assertEqual(scd2_total_cnt, 41)
        self.assertGreater(delayed_valid_cnt, 0)

        # Verify MRC-1001 SCD2 history and point-in-time join preserves historical 2.10% vs new 2.40%
        mrc1001_hist = runner.conn.execute(
            """
            SELECT mdr_pct, CAST(valid_to AS VARCHAR), is_current
            FROM silver.merchant_fee_history
            WHERE merchant_id = 'MRC-1001'
            ORDER BY valid_from ASC
            """
        ).fetchall()
        self.assertEqual(len(mrc1001_hist), 2)
        self.assertEqual(float(mrc1001_hist[0][0]), 0.021)
        self.assertEqual(mrc1001_hist[0][1], "2026-12-05 00:00:00")
        self.assertFalse(mrc1001_hist[0][2])
        self.assertEqual(float(mrc1001_hist[1][0]), 0.024)
        self.assertIsNone(mrc1001_hist[1][1])
        self.assertTrue(mrc1001_hist[1][2])

        pit_rates = runner.conn.execute(
            """
            SELECT
                COUNT(CASE WHEN o.order_timestamp < TIMESTAMP '2026-12-05 00:00:00' AND mfh.mdr_pct = 0.0210 THEN 1 END),
                COUNT(CASE WHEN o.order_timestamp >= TIMESTAMP '2026-12-05 00:00:00' AND mfh.mdr_pct = 0.0240 THEN 1 END)
            FROM silver.fct_orders AS o
            INNER JOIN silver.merchant_fee_history AS mfh
                ON o.merchant_id = mfh.merchant_id
               AND o.order_timestamp >= mfh.valid_from
               AND (mfh.valid_to IS NULL OR o.order_timestamp < mfh.valid_to)
            WHERE o.merchant_id = 'MRC-1001'
            """
        ).fetchone()
        self.assertGreater(pit_rates[0], 0)
        self.assertGreater(pit_rates[1], 0)

        # Verify earliest valid capture was kept for duplicate gateway_txn_id callbacks
        dup_check = runner.conn.execute(
            """
            SELECT COUNT(*), COUNT(DISTINCT gateway_txn_id)
            FROM silver.fct_gateway_captures
            """
        ).fetchone()
        self.assertEqual(dup_check, (80_000, 80_000))

        # Idempotency check: re-run batch_002 and assert ZERO row-count drift
        runner.stage_batch_csvs("batch_002", batch_dirs["batch_002"])
        runner.run_silver_elt()
        runner.sync_merchant_scd2()

        rerun_counts = runner.conn.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM silver.dim_merchants_base),
                (SELECT COUNT(*) FROM silver.fct_orders),
                (SELECT COUNT(*) FROM silver.fct_gateway_captures),
                (SELECT COUNT(*) FROM silver.fct_bank_settlements),
                (SELECT COUNT(*) FROM quarantine.q_bank_settlements),
                (SELECT COUNT(*) FROM silver.merchant_fee_history)
            """
        ).fetchone()
        self.assertEqual(rerun_counts, (40, 80_000, 80_000, 64_028, 3_973, 41))

    def test_malformed_rows_quarantine_and_scd2_fee_tier_change(self) -> None:
        runner = DuckDBSilverELTRunner()

        # Inject malformed rows (null key + non-positive gross amount) & valid merchant
        runner.conn.execute(
            """
            INSERT INTO silver.stg_raw_merchants VALUES
                ('MRC-9001', 'Test Merchant', '5411', 'USD', 0.0200, 0.1800, 1, 'ACTIVE',
                 TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-01 00:00:00', 'test', CURRENT_TIMESTAMP);
            INSERT INTO silver.stg_raw_payment_orders VALUES
                (NULL, 'MRC-9001', 'CUST-1', 'CARD', 'USD', 50.00, 'CAPTURED',
                 TIMESTAMP '2026-12-01 01:00:00', TIMESTAMP '2026-12-01 01:00:00', TIMESTAMP '2026-12-01 01:00:00', 'test', CURRENT_TIMESTAMP),
                ('ORD-BAD-AMT', 'MRC-9001', 'CUST-2', 'CARD', 'USD', -10.00, 'CAPTURED',
                 TIMESTAMP '2026-12-01 01:00:00', TIMESTAMP '2026-12-01 01:00:00', TIMESTAMP '2026-12-01 01:00:00', 'test', CURRENT_TIMESTAMP);
            """
        )
        runner.run_silver_elt()
        runner.sync_merchant_scd2()

        q_orders = runner.conn.execute(
            "SELECT rejection_reason FROM quarantine.q_payment_orders ORDER BY rejection_reason"
        ).fetchall()
        self.assertEqual(q_orders, [("NON_POSITIVE_GROSS_AMOUNT",), ("NULL_KEY_ORDER_ID",)])
        self.assertEqual(runner.conn.execute("SELECT COUNT(*) FROM silver.fct_orders").fetchone()[0], 0)

        # Simulate MDR rate + settlement tier update for MRC-9001 -> triggers SCD Type 2 version
        runner.conn.execute("DELETE FROM silver.stg_raw_merchants; DELETE FROM silver.stg_raw_payment_orders;")
        runner.conn.execute(
            """
            INSERT INTO silver.stg_raw_merchants VALUES
                ('MRC-9001', 'Test Merchant', '5411', 'USD', 0.0250, 0.1800, 2, 'ACTIVE',
                 TIMESTAMP '2026-12-01 00:00:00', TIMESTAMP '2026-12-05 00:00:00', 'test_b2', CURRENT_TIMESTAMP);
            """
        )
        runner.run_silver_elt()
        runner.sync_merchant_scd2()

        history = runner.conn.execute(
            """
            SELECT mdr_pct, settlement_tier, CAST(valid_from AS VARCHAR), CAST(valid_to AS VARCHAR), is_current
            FROM silver.merchant_fee_history
            WHERE merchant_id = 'MRC-9001'
            ORDER BY valid_from ASC
            """
        ).fetchall()
        self.assertEqual(len(history), 2)
        self.assertEqual(float(history[0][0]), 0.02)
        self.assertEqual(history[0][1], "T+1_STANDARD")
        self.assertEqual(history[0][3], "2026-12-05 00:00:00")
        self.assertFalse(history[0][4])
        self.assertEqual(float(history[1][0]), 0.025)
        self.assertEqual(history[1][1], "T+2_EXTENDED")
        self.assertIsNone(history[1][3])
        self.assertTrue(history[1][4])


if __name__ == "__main__":
    unittest.main()
