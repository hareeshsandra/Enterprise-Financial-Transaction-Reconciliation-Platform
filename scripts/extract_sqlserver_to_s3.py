"""
Module 2: Live SQL Server -> S3 Watermarked Incremental Extractor
================================================================
Live-connector wrapper complementing the offline synthetic generator
(`scripts/generate_payment_data.py`). Connects to `PaymentLedgerSource`
over `pyodbc`, drives the two-phase watermark stored procedures
(`dbo.usp_BeginExtract`, `dbo.usp_GetDelta`, `dbo.usp_CommitExtract`,
`dbo.usp_AbortExtract`), writes CSVs locally, builds `manifest.json`,
uploads/verifies against S3 via `export_and_upload_s3.py` helpers, and
advances watermarks ONLY after all 4 tables and S3 checks succeed.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import export_and_upload_s3 as s3_mod  # noqa: E402

PROJECT_ROOT = SCRIPTS_DIR.parent
DEFAULT_EXPORT_DIR = PROJECT_ROOT / "data" / "raw"


def build_odbc_connection_string(
    server: str,
    database: str,
    driver: str = "ODBC Driver 18 for SQL Server",
    trusted_connection: bool = True,
    username: Optional[str] = None,
    password: Optional[str] = None,
) -> str:
    """Construct a SQL Server ODBC connection string from explicit or env settings."""
    parts = [
        f"DRIVER={{{driver}}}",
        f"SERVER={server}",
        f"DATABASE={database}",
        "TrustServerCertificate=yes",
    ]
    if trusted_connection:
        parts.append("Trusted_Connection=yes")
    else:
        if not username or not password:
            raise ValueError("SQL Server username and password are required when trusted_connection=False.")
        parts.append(f"UID={username}")
        parts.append(f"PWD={password}")
    return ";".join(parts)


def create_sqlserver_connection(conn_str: str) -> Any:
    """Open a pyodbc connection lazily so offline tests do not require pyodbc."""
    try:
        import pyodbc  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "pyodbc is required for live SQL Server extraction. "
            "Install it with `pip install pyodbc`."
        ) from exc
    return pyodbc.connect(conn_str, autocommit=False)


def _format_cell(val: Any) -> Any:
    """Normalize SQL Server Decimal and datetime values cleanly for CSV export."""
    if isinstance(val, Decimal):
        return f"{val:.2f}" if abs(val.as_tuple().exponent) <= 2 else str(val)
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return val


def export_delta_table_to_csv(cursor: Any, table_name: str, batch_id: str, out_csv: Path) -> int:
    """Call dbo.usp_GetDelta for one table and stream rows to CSV; return row count."""
    cursor.execute("EXEC dbo.usp_GetDelta @table_name = ?, @batch_id = ?;", table_name, batch_id)
    while cursor.description is None:
        if not cursor.nextset():
            raise RuntimeError(f"dbo.usp_GetDelta returned no result set for table '{table_name}'.")

    columns = [col[0] for col in cursor.description]
    rows = cursor.fetchall()

    out_csv.parent.mkdir(parents=True, exist_ok=True)
    with out_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([_format_cell(cell) for cell in row])

    return len(rows)


def extract_and_upload(
    conn: Any,
    batch_id: str,
    output_dir: Path,
    bucket: str,
    prefix: str = "raw",
    partition_date: Optional[str] = None,
    dry_run: bool = False,
    verify_s3: bool = True,
    s3_client: Any = None,
    upper_bound_ts: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Execute end-to-end watermarked extraction from SQL Server -> CSV -> S3:
      1. dbo.usp_BeginExtract(@batch_id)
      2. dbo.usp_GetDelta(@table, @batch_id) for all 4 tables -> CSV + SHA-256
      3. Build manifest.json & upload/verify S3 (skipped in --dry-run)
      4. dbo.usp_CommitExtract(@batch_id, @expected_rows) on success,
         or dbo.usp_AbortExtract(@batch_id, @reason) on any error.
    """
    cursor = conn.cursor()
    part_date = partition_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    batch_dir = output_dir / batch_id
    manifest_path = batch_dir / "manifest.json"
    normalized_prefix = prefix.strip("/")

    total_exported_rows = 0
    file_entries: List[Dict[str, Any]] = []
    began_extract = False

    try:
        if upper_bound_ts:
            cursor.execute(
                "EXEC dbo.usp_BeginExtract @batch_id = ?, @upper_bound_ts = ?;",
                batch_id,
                upper_bound_ts,
            )
        else:
            cursor.execute("EXEC dbo.usp_BeginExtract @batch_id = ?;", batch_id)
        conn.commit()
        began_extract = True

        for table_name in s3_mod.LEDGER_TABLES:
            csv_path = batch_dir / f"{table_name}.csv"
            exported_rows = export_delta_table_to_csv(cursor, table_name, batch_id, csv_path)
            conn.commit()

            sha256_hex, md5_hex, size_bytes, csv_row_count = s3_mod.compute_file_hashes_and_rows(csv_path)
            if csv_row_count != exported_rows:
                raise RuntimeError(
                    f"CSV row count mismatch for {table_name}: cursor={exported_rows}, file={csv_row_count}"
                )

            s3_key = f"{normalized_prefix}/date={part_date}/batch_id={batch_id}/{table_name}.csv"
            file_entries.append(
                {
                    "batch_id": batch_id,
                    "source_folder": batch_dir.name,
                    "partition_date": part_date,
                    "table_name": table_name,
                    "file_name": csv_path.name,
                    "relative_path": csv_path.relative_to(output_dir).as_posix(),
                    "s3_bucket": bucket,
                    "s3_key": s3_key,
                    "s3_uri": f"s3://{bucket}/{s3_key}",
                    "row_count": csv_row_count,
                    "size_bytes": size_bytes,
                    "sha256": sha256_hex,
                    "md5": md5_hex,
                }
            )
            total_exported_rows += csv_row_count

        manifest: Dict[str, Any] = {
            "schema_version": "1.0",
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "raw_dir": str(output_dir),
            "s3_bucket": bucket,
            "s3_prefix": normalized_prefix,
            "total_batches": 1,
            "total_files": len(file_entries),
            "total_rows": total_exported_rows,
            "total_bytes": sum(e["size_bytes"] for e in file_entries),
            "batches": [
                {
                    "batch_id": batch_id,
                    "source_folder": batch_dir.name,
                    "partition_date": part_date,
                    "file_count": len(file_entries),
                    "total_rows": total_exported_rows,
                    "total_bytes": sum(e["size_bytes"] for e in file_entries),
                    "files": file_entries,
                }
            ],
        }
        s3_mod.write_manifest(manifest, manifest_path)

        if dry_run:
            local_errors = s3_mod.verify_local_against_manifest(manifest, output_dir)
            if local_errors:
                raise RuntimeError("; ".join(local_errors))
        else:
            client = s3_client or s3_mod.create_s3_client(profile_name=os.getenv("AWS_PROFILE"))
            s3_mod.upload_to_s3(manifest, output_dir, manifest_path, client)
            if verify_s3:
                s3_errors = s3_mod.verify_s3_against_manifest(manifest, client)
                if s3_errors:
                    raise RuntimeError("; ".join(s3_errors))

        cursor.execute(
            "EXEC dbo.usp_CommitExtract @batch_id = ?, @expected_rows = ?;",
            batch_id,
            total_exported_rows,
        )
        conn.commit()
        return manifest

    except Exception as exc:
        conn.rollback()
        if began_extract:
            try:
                cursor.execute(
                    "EXEC dbo.usp_AbortExtract @batch_id = ?, @reason = ?;",
                    batch_id,
                    str(exc)[:380],
                )
                conn.commit()
            except Exception:
                conn.rollback()
        raise


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Live SQL Server watermarked extractor -> CSV manifest -> S3 upload."
    )
    parser.add_argument("--batch-id", required=True, help="Unique batch identifier (e.g., batch_003).")
    parser.add_argument("--server", default=os.getenv("SQL_SERVER_HOST", "localhost"))
    parser.add_argument("--database", default=os.getenv("SQL_SERVER_DATABASE", "PaymentLedgerSource"))
    parser.add_argument("--driver", default="ODBC Driver 18 for SQL Server")
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_EXPORT_DIR)
    parser.add_argument("--bucket", default=os.getenv("S3_BUCKET", "payment-ledger-raw-dev"))
    parser.add_argument("--prefix", default="raw")
    parser.add_argument("--partition-date", default=None)
    parser.add_argument("--dry-run", action="store_true", help="Export CSVs and manifest locally without S3 upload.")
    parser.add_argument("--no-verify", action="store_true", help="Skip S3 ETag/size verification after upload.")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    trusted = os.getenv("SQL_SERVER_TRUSTED_CONNECTION", "yes").lower() in ("yes", "true", "1")
    conn_str = build_odbc_connection_string(
        server=args.server,
        database=args.database,
        driver=args.driver,
        trusted_connection=trusted,
        username=os.getenv("SQL_SERVER_USER"),
        password=os.getenv("SQL_SERVER_PASSWORD"),
    )
    conn = create_sqlserver_connection(conn_str)
    try:
        manifest = extract_and_upload(
            conn=conn,
            batch_id=args.batch_id,
            output_dir=args.output_dir,
            bucket=args.bucket,
            prefix=args.prefix,
            partition_date=args.partition_date,
            dry_run=args.dry_run,
            verify_s3=not args.no_verify,
        )
        print(
            f"Completed batch={args.batch_id}: exported {manifest['total_rows']:,} rows "
            f"across {manifest['total_files']} files (dry_run={args.dry_run})."
        )
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
