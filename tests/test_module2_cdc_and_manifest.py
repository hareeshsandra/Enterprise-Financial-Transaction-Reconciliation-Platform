"""
Module 2 Offline Verification Tests:
  1. Two-phase watermark commit / abort / missing-table & row-mismatch rollback safety
  2. T-SQL procedure contract presence in `sql/sql_server/02_cdc_watermark_procs.sql`
  3. SHA-256 manifest generation, --dry-run execution, and S3 ETag/size verification
  4. Live SQL Server -> S3 extractor workflow (`extract_sqlserver_to_s3.py`) with mocks
"""

from __future__ import annotations

import csv
import hashlib
import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import export_and_upload_s3 as s3_mod  # noqa: E402
import extract_sqlserver_to_s3 as sql_s3_mod  # noqa: E402


class LocalWatermarkHarness:
    """Offline DuckDB mirror of the two-phase dbo.etl_watermark protocol."""

    def __init__(self) -> None:
        self.conn = duckdb.connect(":memory:")
        self.conn.execute(
            """
            CREATE TABLE etl_watermark (
                table_name VARCHAR PRIMARY KEY,
                last_watermark_ts TIMESTAMP NOT NULL,
                last_batch_id VARCHAR NOT NULL,
                rows_processed BIGINT NOT NULL,
                pending_watermark_ts TIMESTAMP,
                pending_batch_id VARCHAR,
                pending_expected_rows BIGINT,
                extract_status VARCHAR NOT NULL
            );
            CREATE TABLE etl_extract_log (
                batch_id VARCHAR NOT NULL,
                table_name VARCHAR NOT NULL,
                window_start_ts TIMESTAMP NOT NULL,
                window_end_ts TIMESTAMP NOT NULL,
                extracted_rows BIGINT,
                expected_rows BIGINT,
                status VARCHAR NOT NULL,
                error_message VARCHAR,
                PRIMARY KEY (batch_id, table_name)
            );
            CREATE TABLE merchants (
                merchant_id VARCHAR PRIMARY KEY,
                updated_at TIMESTAMP NOT NULL
            );
            CREATE TABLE payment_orders (
                order_id VARCHAR PRIMARY KEY,
                gross_amount DECIMAL(18,2) NOT NULL,
                updated_at TIMESTAMP NOT NULL
            );
            """
        )
        self.conn.execute(
            """
            INSERT INTO etl_watermark VALUES
                ('merchants', TIMESTAMP '1900-01-01 00:00:00', 'INIT_SEED', 0, NULL, NULL, NULL, 'IDLE'),
                ('payment_orders', TIMESTAMP '1900-01-01 00:00:00', 'INIT_SEED', 0, NULL, NULL, NULL, 'IDLE');
            """
        )

    def begin_extract(self, batch_id: str, upper_bound_ts: str) -> None:
        active = self.conn.execute(
            "SELECT pending_batch_id FROM etl_watermark WHERE extract_status = 'IN_PROGRESS'"
        ).fetchall()
        if active and active[0][0] != batch_id:
            raise RuntimeError("Another CDC extract batch is already IN_PROGRESS.")

        committed = self.conn.execute(
            "SELECT 1 FROM etl_extract_log WHERE batch_id = ? AND status = 'COMMITTED'",
            [batch_id],
        ).fetchall()
        if committed:
            raise RuntimeError("Batch ID has already been committed.")

        self.conn.execute(
            """
            UPDATE etl_watermark
            SET pending_watermark_ts = CAST(? AS TIMESTAMP),
                pending_batch_id = ?,
                pending_expected_rows = 0,
                extract_status = 'IN_PROGRESS'
            """,
            [upper_bound_ts, batch_id],
        )
        self.conn.execute(
            """
            INSERT INTO etl_extract_log
            SELECT ?, table_name, last_watermark_ts, pending_watermark_ts, NULL, NULL, 'STARTED', NULL
            FROM etl_watermark
            """,
            [batch_id],
        )

    def get_delta(self, table_name: str, batch_id: str) -> List[tuple]:
        row = self.conn.execute(
            """
            SELECT last_watermark_ts, pending_watermark_ts
            FROM etl_watermark
            WHERE table_name = ? AND pending_batch_id = ? AND extract_status = 'IN_PROGRESS'
            """,
            [table_name, batch_id],
        ).fetchone()
        if not row or row[1] is None:
            raise RuntimeError("No IN_PROGRESS extract window found.")

        if table_name == "merchants":
            rows = self.conn.execute(
                """
                SELECT merchant_id, updated_at
                FROM merchants
                WHERE updated_at > ? AND updated_at <= ?
                ORDER BY updated_at ASC, merchant_id ASC
                """,
                [row[0], row[1]],
            ).fetchall()
        else:
            rows = self.conn.execute(
                f"""
                SELECT order_id, gross_amount, updated_at
                FROM {table_name}
                WHERE updated_at > ? AND updated_at <= ?
                ORDER BY updated_at ASC, order_id ASC
                """,
                [row[0], row[1]],
            ).fetchall()

        self.conn.execute(
            "UPDATE etl_watermark SET pending_expected_rows = ? WHERE table_name = ? AND pending_batch_id = ?",
            [len(rows), table_name, batch_id],
        )
        self.conn.execute(
            "UPDATE etl_extract_log SET extracted_rows = ?, status = 'EXTRACTED' WHERE batch_id = ? AND table_name = ?",
            [len(rows), batch_id, table_name],
        )
        return rows

    def abort_extract(self, batch_id: str, reason: str = "Aborted") -> None:
        self.conn.execute(
            """
            UPDATE etl_watermark
            SET pending_watermark_ts = NULL,
                pending_batch_id = NULL,
                pending_expected_rows = NULL,
                extract_status = 'IDLE'
            WHERE pending_batch_id = ? AND extract_status = 'IN_PROGRESS'
            """,
            [batch_id],
        )
        self.conn.execute(
            """
            UPDATE etl_extract_log
            SET status = 'ABORTED', error_message = ?
            WHERE batch_id = ? AND status IN ('STARTED', 'EXTRACTED')
            """,
            [reason, batch_id],
        )

    def commit_extract(self, batch_id: str, expected_rows: int) -> None:
        row = self.conn.execute(
            """
            SELECT SUM(COALESCE(pending_expected_rows, 0))
            FROM etl_watermark
            WHERE pending_batch_id = ? AND extract_status = 'IN_PROGRESS'
            """,
            [batch_id],
        ).fetchone()
        if not row or row[0] is None:
            raise RuntimeError("No IN_PROGRESS extract found.")

        expected_tables = int(self.conn.execute("SELECT COUNT(*) FROM etl_watermark").fetchone()[0])
        extracted_tables = int(
            self.conn.execute(
                """
                SELECT COUNT(DISTINCT table_name)
                FROM etl_extract_log
                WHERE batch_id = ? AND status = 'EXTRACTED'
                """,
                [batch_id],
            ).fetchone()[0]
        )
        if extracted_tables != expected_tables:
            self.abort_extract(
                batch_id,
                f"Incomplete extraction: {extracted_tables}/{expected_tables} tables extracted.",
            )
            raise RuntimeError(f"Incomplete extraction: {extracted_tables}/{expected_tables} tables extracted.")

        actual_rows = int(row[0])
        if actual_rows != expected_rows:
            self.abort_extract(batch_id, f"Row count mismatch: expected={expected_rows}, actual={actual_rows}")
            raise ValueError(f"Row count mismatch: expected={expected_rows}, actual={actual_rows}")

        self.conn.execute(
            """
            UPDATE etl_watermark
            SET last_watermark_ts = pending_watermark_ts,
                last_batch_id = ?,
                rows_processed = pending_expected_rows,
                pending_watermark_ts = NULL,
                pending_batch_id = NULL,
                pending_expected_rows = NULL,
                extract_status = 'IDLE'
            WHERE pending_batch_id = ? AND extract_status = 'IN_PROGRESS'
            """,
            [batch_id, batch_id],
        )
        self.conn.execute(
            """
            UPDATE etl_extract_log
            SET expected_rows = ?, status = 'COMMITTED'
            WHERE batch_id = ? AND status IN ('STARTED', 'EXTRACTED')
            """,
            [expected_rows, batch_id],
        )


class FakeS3Client:
    """In-memory S3 mock storing uploaded bytes, ETags, and metadata."""

    def __init__(self) -> None:
        self.objects: Dict[tuple, Dict[str, Any]] = {}

    def upload_file(
        self,
        Filename: str,
        Bucket: str,
        Key: str,
        ExtraArgs: Dict[str, Any] | None = None,
        Config: Any = None,
    ) -> None:
        data = Path(Filename).read_bytes()
        etag = hashlib.md5(data).hexdigest()
        self.objects[(Bucket, Key)] = {
            "ContentLength": len(data),
            "ETag": f'"{etag}"',
            "Metadata": dict((ExtraArgs or {}).get("Metadata", {})),
        }

    def head_object(self, Bucket: str, Key: str) -> Dict[str, Any]:
        if (Bucket, Key) not in self.objects:
            raise KeyError(f"NoSuchKey: s3://{Bucket}/{Key}")
        return self.objects[(Bucket, Key)]


class TestModule2CDCAndManifest(unittest.TestCase):
    def test_sql_procedures_file_contains_required_procs_and_guards(self) -> None:
        sql_path = PROJECT_ROOT / "sql" / "sql_server" / "02_cdc_watermark_procs.sql"
        self.assertTrue(sql_path.is_file(), "Missing 02_cdc_watermark_procs.sql")
        content = sql_path.read_text(encoding="utf-8")
        for symbol in (
            "USE PaymentLedgerSource;",
            "dbo.usp_BeginExtract",
            "dbo.usp_GetDelta",
            "dbo.usp_CommitExtract",
            "dbo.usp_AbortExtract",
            "ROLLBACK TRAN",
        ):
            self.assertIn(symbol, content)

    def test_watermark_commit_abort_and_mismatch_rollback_safety(self) -> None:
        wm = LocalWatermarkHarness()
        wm.conn.execute(
            """
            INSERT INTO payment_orders VALUES
                ('ORD-1', 100.00, TIMESTAMP '2026-12-01 10:00:00'),
                ('ORD-2', 200.00, TIMESTAMP '2026-12-01 12:00:00'),
                ('ORD-3', 300.00, TIMESTAMP '2026-12-02 09:00:00');
            """
        )

        # 1. BeginExtract freezes upper bound without moving last_watermark_ts
        wm.begin_extract("BATCH_001", "2026-12-01 23:59:59")
        state = wm.conn.execute(
            "SELECT CAST(last_watermark_ts AS VARCHAR), CAST(pending_watermark_ts AS VARCHAR), extract_status FROM etl_watermark"
        ).fetchone()
        self.assertEqual(state[0], "1900-01-01 00:00:00")
        self.assertEqual(state[1], "2026-12-01 23:59:59")
        self.assertEqual(state[2], "IN_PROGRESS")

        # 2. Overlapping batch is blocked while IN_PROGRESS
        with self.assertRaises(RuntimeError):
            wm.begin_extract("BATCH_999", "2026-12-02 23:59:59")

        # 3. GetDelta only reads rows <= frozen upper bound (excludes ORD-3)
        delta = wm.get_delta("payment_orders", "BATCH_001")
        self.assertEqual([r[0] for r in delta], ["ORD-1", "ORD-2"])

        # 3b. Missing-table commit safety: committing before all expected tables extracted aborts cleanly
        with self.assertRaises(RuntimeError):
            wm.commit_extract("BATCH_001", expected_rows=2)

        state_after_incomplete = wm.conn.execute(
            "SELECT CAST(last_watermark_ts AS VARCHAR), extract_status FROM etl_watermark WHERE table_name = 'payment_orders'"
        ).fetchone()
        self.assertEqual(state_after_incomplete[0], "1900-01-01 00:00:00")
        self.assertEqual(state_after_incomplete[1], "IDLE")

        # 4. Row count mismatch rolls back and leaves last_watermark_ts untouched
        wm.begin_extract("BATCH_001_MISMATCH", "2026-12-01 23:59:59")
        wm.get_delta("merchants", "BATCH_001_MISMATCH")
        wm.get_delta("payment_orders", "BATCH_001_MISMATCH")
        with self.assertRaises(ValueError):
            wm.commit_extract("BATCH_001_MISMATCH", expected_rows=99)

        state_after_mismatch = wm.conn.execute(
            "SELECT CAST(last_watermark_ts AS VARCHAR), pending_watermark_ts, extract_status FROM etl_watermark WHERE table_name = 'payment_orders'"
        ).fetchone()
        self.assertEqual(state_after_mismatch[0], "1900-01-01 00:00:00")
        self.assertIsNone(state_after_mismatch[1])
        self.assertEqual(state_after_mismatch[2], "IDLE")

        # 5. Explicit AbortExtract leaves watermark unchanged
        wm.begin_extract("BATCH_001_RETRY", "2026-12-01 23:59:59")
        wm.get_delta("merchants", "BATCH_001_RETRY")
        wm.get_delta("payment_orders", "BATCH_001_RETRY")
        wm.abort_extract("BATCH_001_RETRY", "Simulated S3 upload failure")
        state_after_abort = wm.conn.execute(
            "SELECT CAST(last_watermark_ts AS VARCHAR), extract_status FROM etl_watermark WHERE table_name = 'payment_orders'"
        ).fetchone()
        self.assertEqual(state_after_abort[0], "1900-01-01 00:00:00")
        self.assertEqual(state_after_abort[1], "IDLE")

        # 6. Matching expected_rows after all tables extracted commits and advances last_watermark_ts
        wm.begin_extract("BATCH_001_FINAL", "2026-12-01 23:59:59")
        wm.get_delta("merchants", "BATCH_001_FINAL")
        wm.get_delta("payment_orders", "BATCH_001_FINAL")
        wm.commit_extract("BATCH_001_FINAL", expected_rows=2)
        committed_state = wm.conn.execute(
            "SELECT CAST(last_watermark_ts AS VARCHAR), last_batch_id, rows_processed, extract_status FROM etl_watermark WHERE table_name = 'payment_orders'"
        ).fetchone()
        self.assertEqual(committed_state[0], "2026-12-01 23:59:59")
        self.assertEqual(committed_state[1], "BATCH_001_FINAL")
        self.assertEqual(committed_state[2], 2)
        self.assertEqual(committed_state[3], "IDLE")

        # 7. Next extract picks up only ORD-3
        wm.begin_extract("BATCH_002", "2026-12-02 23:59:59")
        wm.get_delta("merchants", "BATCH_002")
        next_delta = wm.get_delta("payment_orders", "BATCH_002")
        self.assertEqual([r[0] for r in next_delta], ["ORD-3"])

    def _write_sample_batch_dir(self, base_dir: Path, folder_name: str, batch_id: str, rows: int) -> None:
        bdir = base_dir / folder_name
        bdir.mkdir(parents=True, exist_ok=True)
        with (bdir / "etl_watermark.csv").open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["table_name", "last_watermark_ts", "last_batch_id", "rows_processed", "updated_at"])
            writer.writerow(["payment_orders", "2026-12-04 00:00:00.000", batch_id, rows, "2026-12-04 00:00:00.000"])

        with (bdir / "payment_orders.csv").open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["order_id", "gross_amount"])
            for i in range(rows):
                writer.writerow([f"{folder_name}-ORD-{i}", "125.50"])

    def test_manifest_dry_run_sha256_and_tamper_detection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            manifest_path = raw_dir / "manifest.json"
            self._write_sample_batch_dir(raw_dir, "initial", "BATCH_20261201_00", 3)
            self._write_sample_batch_dir(raw_dir, "batch_001", "BATCH_20261204_01", 2)
            self._write_sample_batch_dir(raw_dir, "batch_02_incremental", "BATCH_20261205_02", 4)

            rc = s3_mod.main(
                [
                    "--raw-dir", str(raw_dir),
                    "--manifest-path", str(manifest_path),
                    "--bucket", "test-payment-bucket",
                    "--dry-run",
                ]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(manifest_path.is_file())

            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            self.assertEqual([b["batch_id"] for b in manifest["batches"]], ["initial", "batch_001", "batch_002"])
            self.assertEqual(manifest["total_rows"], 9)

            first_entry = manifest["batches"][0]["files"][0]
            self.assertEqual(
                first_entry["s3_key"],
                "raw/date=2026-12-01/batch_id=initial/payment_orders.csv",
            )
            expected_sha = hashlib.sha256((raw_dir / "initial" / "payment_orders.csv").read_bytes()).hexdigest()
            self.assertEqual(first_entry["sha256"], expected_sha)

            # Tamper local file -> verify_local_against_manifest detects mismatch
            with (raw_dir / "initial" / "payment_orders.csv").open("a", encoding="utf-8", newline="") as f:
                f.write("TAMPERED,999.99\n")
            errors = s3_mod.verify_local_against_manifest(manifest, raw_dir)
            self.assertGreater(len(errors), 0)

    def test_s3_upload_and_etag_size_verification(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            manifest_path = raw_dir / "manifest.json"
            self._write_sample_batch_dir(raw_dir, "initial", "BATCH_20261201_00", 2)
            self._write_sample_batch_dir(raw_dir, "batch_001", "BATCH_20261204_01", 2)
            self._write_sample_batch_dir(raw_dir, "batch_002", "BATCH_20261205_02", 2)

            manifest = s3_mod.build_manifest(raw_dir=raw_dir, bucket="unit-test-bucket")
            s3_mod.write_manifest(manifest, manifest_path)

            fake_s3 = FakeS3Client()
            # Upload objects manually via fake_s3 (avoids boto3 TransferConfig import if absent)
            for entry in s3_mod.iter_manifest_files(manifest):
                fake_s3.upload_file(
                    Filename=str(raw_dir / entry["relative_path"]),
                    Bucket=entry["s3_bucket"],
                    Key=entry["s3_key"],
                    ExtraArgs={"Metadata": {"sha256": entry["sha256"]}},
                )

            self.assertEqual(s3_mod.verify_s3_against_manifest(manifest, fake_s3), [])

            # Simulate corrupt remote ETag / size
            target = manifest["batches"][1]["files"][0]
            fake_s3.objects[(target["s3_bucket"], target["s3_key"])]["ContentLength"] += 10
            fake_s3.objects[(target["s3_bucket"], target["s3_key"])]["ETag"] = '"deadbeef"'
            errors = s3_mod.verify_s3_against_manifest(manifest, fake_s3)
            self.assertEqual(len(errors), 2)

    def test_extract_sqlserver_to_s3_commit_and_abort_paths(self) -> None:
        class FakeCursor:
            def __init__(self, fail_table: str | None = None) -> None:
                self.calls: List[tuple] = []
                self.description: Any = None
                self._rows: List[tuple] = []
                self.fail_table = fail_table

            def execute(self, sql: str, *params: Any) -> None:
                self.calls.append((sql, params))
                if "usp_GetDelta" in sql:
                    tbl = params[0]
                    if tbl == self.fail_table:
                        raise RuntimeError("Simulated SQL Server read failure")
                    self.description = [(f"{tbl}_id",), ("amount",)]
                    self._rows = [(f"{tbl}-1", "10.00")]
                else:
                    self.description = None
                    self._rows = []

            def fetchall(self) -> List[tuple]:
                return self._rows

            def nextset(self) -> bool:
                return False

        class FakeConn:
            def __init__(self, cursor: FakeCursor) -> None:
                self._cursor = cursor
                self.committed = 0
                self.rolled_back = 0

            def cursor(self) -> FakeCursor:
                return self._cursor

            def commit(self) -> None:
                self.committed += 1

            def rollback(self) -> None:
                self.rolled_back += 1

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp)
            ok_cursor = FakeCursor()
            ok_conn = FakeConn(ok_cursor)
            manifest = sql_s3_mod.extract_and_upload(
                conn=ok_conn,
                batch_id="batch_live_01",
                output_dir=out_dir,
                bucket="test-bucket",
                partition_date="2026-12-06",
                dry_run=True,
            )
            self.assertEqual(manifest["total_files"], 4)
            self.assertEqual(manifest["total_rows"], 4)
            self.assertTrue((out_dir / "batch_live_01" / "manifest.json").is_file())
            self.assertIn("usp_CommitExtract", ok_cursor.calls[-1][0])
            self.assertEqual(ok_cursor.calls[-1][1], ("batch_live_01", 4))

            # Failure path aborts watermark without calling usp_CommitExtract
            bad_cursor = FakeCursor(fail_table="gateway_captures")
            bad_conn = FakeConn(bad_cursor)
            with self.assertRaises(RuntimeError):
                sql_s3_mod.extract_and_upload(
                    conn=bad_conn,
                    batch_id="batch_live_fail",
                    output_dir=out_dir,
                    bucket="test-bucket",
                    partition_date="2026-12-06",
                    dry_run=True,
                )
            sql_history = [c[0] for c in bad_cursor.calls]
            self.assertTrue(any("usp_AbortExtract" in s for s in sql_history))
            self.assertFalse(any("usp_CommitExtract" in s for s in sql_history))


if __name__ == "__main__":
    unittest.main()
