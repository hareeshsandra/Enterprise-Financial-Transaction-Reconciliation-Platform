"""
Module 2: S3 Manifest Generator, Uploader, and Verifier
======================================================
Builds `manifest.json` with SHA-256 checksums, MD5 digests (for S3 ETag
verification), byte sizes, and CSV row counts for `initial`, `batch_001`,
and `batch_002`.

Supports:
  --dry-run   Validate local CSVs and write manifest.json without AWS credentials.
  --verify    Compare S3 object sizes & ETags (or local files in --dry-run)
              against manifest.json.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"
DEFAULT_MANIFEST_PATH = DEFAULT_RAW_DIR / "manifest.json"

# Supports both Module 1 folder names (batch_00_initial, ...) and canonical names (initial, ...)
BATCH_FOLDER_SPECS: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("initial", ("initial", "batch_00_initial")),
    ("batch_001", ("batch_001", "batch_01_incremental")),
    ("batch_002", ("batch_002", "batch_02_incremental")),
)

LEDGER_TABLES = ("merchants", "payment_orders", "gateway_captures", "bank_settlements")
BATCH_DATE_RE = re.compile(r"BATCH_(\d{4})(\d{2})(\d{2})_")
SINGLE_PART_THRESHOLD_BYTES = 100 * 1024 * 1024  # 100 MB so S3 ETag equals MD5 hex


def compute_file_hashes_and_rows(csv_path: Path) -> Tuple[str, str, int, int]:
    """Return (sha256_hex, md5_hex, size_bytes, data_row_count) for a CSV file."""
    sha256_hash = hashlib.sha256()
    md5_hash = hashlib.md5()
    size_bytes = 0

    with csv_path.open("rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            sha256_hash.update(chunk)
            md5_hash.update(chunk)
            size_bytes += len(chunk)

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError(f"CSV file is empty (missing header): {csv_path}") from exc
        if not header:
            raise ValueError(f"CSV file has empty header row: {csv_path}")
        row_count = sum(1 for _ in reader)

    return sha256_hash.hexdigest(), md5_hash.hexdigest(), size_bytes, row_count


def resolve_batch_dir(raw_dir: Path, candidates: Tuple[str, ...]) -> Optional[Path]:
    """Find the first matching batch folder under raw_dir."""
    for name in candidates:
        candidate = raw_dir / name
        if candidate.is_dir():
            return candidate
    return None


def infer_partition_date(batch_dir: Path, override_date: Optional[str]) -> str:
    """Infer YYYY-MM-DD partition date from override, etl_watermark.csv, or UTC today."""
    if override_date:
        return override_date

    wm_path = batch_dir / "etl_watermark.csv"
    if wm_path.is_file():
        with wm_path.open("r", encoding="utf-8", newline="") as f:
            for row in csv.DictReader(f):
                batch_id_val = row.get("last_batch_id", "")
                match = BATCH_DATE_RE.search(batch_id_val)
                if match:
                    return f"{match.group(1)}-{match.group(2)}-{match.group(3)}"
                wm_ts = row.get("last_watermark_ts", "")
                if len(wm_ts) >= 10:
                    return wm_ts[:10]

    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def build_manifest(
    raw_dir: Path,
    bucket: str,
    prefix: str = "raw",
    partition_date_override: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate local batch CSVs and build a manifest dict with SHA-256 & row counts."""
    normalized_prefix = prefix.strip("/")
    batches_out: List[Dict[str, Any]] = []
    all_files: List[Dict[str, Any]] = []
    total_rows = 0
    total_bytes = 0

    for canonical_batch_id, folder_candidates in BATCH_FOLDER_SPECS:
        batch_dir = resolve_batch_dir(raw_dir, folder_candidates)
        if batch_dir is None:
            raise FileNotFoundError(
                f"Missing directory for batch '{canonical_batch_id}' under {raw_dir} "
                f"(checked: {', '.join(folder_candidates)})"
            )

        partition_date = infer_partition_date(batch_dir, partition_date_override)
        batch_files: List[Dict[str, Any]] = []

        for table_name in LEDGER_TABLES:
            csv_path = batch_dir / f"{table_name}.csv"
            if not csv_path.is_file():
                continue

            sha256_hex, md5_hex, size_bytes, row_count = compute_file_hashes_and_rows(csv_path)
            s3_key = f"{normalized_prefix}/date={partition_date}/batch_id={canonical_batch_id}/{table_name}.csv"
            rel_path = csv_path.relative_to(raw_dir).as_posix()

            entry = {
                "batch_id": canonical_batch_id,
                "source_folder": batch_dir.name,
                "partition_date": partition_date,
                "table_name": table_name,
                "file_name": csv_path.name,
                "relative_path": rel_path,
                "s3_bucket": bucket,
                "s3_key": s3_key,
                "s3_uri": f"s3://{bucket}/{s3_key}",
                "row_count": row_count,
                "size_bytes": size_bytes,
                "sha256": sha256_hex,
                "md5": md5_hex,
            }
            batch_files.append(entry)
            all_files.append(entry)
            total_rows += row_count
            total_bytes += size_bytes

        if not batch_files:
            raise ValueError(f"No ledger CSV files found in batch directory: {batch_dir}")

        batches_out.append(
            {
                "batch_id": canonical_batch_id,
                "source_folder": batch_dir.name,
                "partition_date": partition_date,
                "file_count": len(batch_files),
                "total_rows": sum(f["row_count"] for f in batch_files),
                "total_bytes": sum(f["size_bytes"] for f in batch_files),
                "files": batch_files,
            }
        )

    return {
        "schema_version": "1.0",
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "raw_dir": str(raw_dir),
        "s3_bucket": bucket,
        "s3_prefix": normalized_prefix,
        "total_batches": len(batches_out),
        "total_files": len(all_files),
        "total_rows": total_rows,
        "total_bytes": total_bytes,
        "batches": batches_out,
    }


def write_manifest(manifest: Dict[str, Any], manifest_path: Path) -> None:
    """Persist manifest.json deterministically formatted to disk."""
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    with manifest_path.open("w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
        f.write("\n")


def iter_manifest_files(manifest: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Flatten file entries from a manifest dictionary."""
    entries: List[Dict[str, Any]] = []
    for batch in manifest.get("batches", []):
        entries.extend(batch.get("files", []))
    return entries


def create_s3_client(profile_name: Optional[str] = None) -> Any:
    """Create a boto3 S3 client lazily so --dry-run works without AWS SDK."""
    try:
        import boto3  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "boto3 is required for live S3 upload/verification. "
            "Install it with `pip install boto3` or run with `--dry-run`."
        ) from exc

    session_kwargs: Dict[str, Any] = {}
    if profile_name:
        session_kwargs["profile_name"] = profile_name
    session = boto3.Session(**session_kwargs)
    return session.client("s3")


def upload_to_s3(
    manifest: Dict[str, Any],
    raw_dir: Path,
    manifest_path: Path,
    s3_client: Any,
) -> int:
    """Upload all CSVs listed in manifest plus manifest.json to S3."""
    from boto3.s3.transfer import TransferConfig  # type: ignore[import-not-found]

    transfer_cfg = TransferConfig(multipart_threshold=SINGLE_PART_THRESHOLD_BYTES)
    uploaded = 0

    for entry in iter_manifest_files(manifest):
        local_file = raw_dir / entry["relative_path"]
        extra_args = {
            "ContentType": "text/csv",
            "Metadata": {
                "sha256": entry["sha256"],
                "row_count": str(entry["row_count"]),
                "batch_id": entry["batch_id"],
            },
        }
        s3_client.upload_file(
            Filename=str(local_file),
            Bucket=entry["s3_bucket"],
            Key=entry["s3_key"],
            ExtraArgs=extra_args,
            Config=transfer_cfg,
        )
        uploaded += 1

    manifest_key = f"{manifest['s3_prefix']}/manifest.json"
    s3_client.upload_file(
        Filename=str(manifest_path),
        Bucket=manifest["s3_bucket"],
        Key=manifest_key,
        ExtraArgs={"ContentType": "application/json"},
        Config=transfer_cfg,
    )
    return uploaded


def verify_local_against_manifest(manifest: Dict[str, Any], raw_dir: Path) -> List[str]:
    """Verify local CSV sizes, SHA-256 checksums, and MD5 against manifest.json."""
    errors: List[str] = []
    for entry in iter_manifest_files(manifest):
        local_file = raw_dir / entry["relative_path"]
        if not local_file.is_file():
            errors.append(f"Missing local file: {local_file}")
            continue

        sha256_hex, md5_hex, size_bytes, row_count = compute_file_hashes_and_rows(local_file)
        if size_bytes != entry["size_bytes"]:
            errors.append(
                f"Size mismatch for {entry['relative_path']}: "
                f"actual={size_bytes}, manifest={entry['size_bytes']}"
            )
        if sha256_hex != entry["sha256"]:
            errors.append(
                f"SHA-256 mismatch for {entry['relative_path']}: "
                f"actual={sha256_hex}, manifest={entry['sha256']}"
            )
        if md5_hex != entry["md5"]:
            errors.append(
                f"MD5 mismatch for {entry['relative_path']}: "
                f"actual={md5_hex}, manifest={entry['md5']}"
            )
        if row_count != entry["row_count"]:
            errors.append(
                f"Row count mismatch for {entry['relative_path']}: "
                f"actual={row_count}, manifest={entry['row_count']}"
            )
    return errors


def verify_s3_against_manifest(manifest: Dict[str, Any], s3_client: Any) -> List[str]:
    """Verify S3 object ContentLength and ETag against manifest.json."""
    errors: List[str] = []
    for entry in iter_manifest_files(manifest):
        bucket = entry["s3_bucket"]
        key = entry["s3_key"]
        try:
            head = s3_client.head_object(Bucket=bucket, Key=key)
        except Exception as exc:
            errors.append(f"S3 head_object failed for s3://{bucket}/{key}: {exc}")
            continue

        remote_size = int(head.get("ContentLength", -1))
        remote_etag = str(head.get("ETag", "")).strip('"').lower()
        expected_size = int(entry["size_bytes"])
        expected_md5 = str(entry["md5"]).lower()

        if remote_size != expected_size:
            errors.append(
                f"S3 size mismatch for s3://{bucket}/{key}: "
                f"remote={remote_size}, manifest={expected_size}"
            )
        if remote_etag != expected_md5:
            errors.append(
                f"S3 ETag mismatch for s3://{bucket}/{key}: "
                f"remote={remote_etag}, manifest_md5={expected_md5}"
            )

        remote_sha = (head.get("Metadata") or {}).get("sha256")
        if remote_sha and remote_sha != entry["sha256"]:
            errors.append(
                f"S3 sha256 metadata mismatch for s3://{bucket}/{key}: "
                f"remote={remote_sha}, manifest={entry['sha256']}"
            )

    return errors


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description="Generate SHA-256 manifest.json and upload/verify payment CSVs on S3."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=DEFAULT_RAW_DIR,
        help=f"Local directory containing batch folders (default: {DEFAULT_RAW_DIR})",
    )
    parser.add_argument(
        "--manifest-path",
        type=Path,
        default=DEFAULT_MANIFEST_PATH,
        help=f"Output path for manifest.json (default: {DEFAULT_MANIFEST_PATH})",
    )
    parser.add_argument(
        "--bucket",
        type=str,
        default=os.getenv("S3_BUCKET", "payment-ledger-raw-dev"),
        help="Target S3 bucket (default: $S3_BUCKET or 'payment-ledger-raw-dev')",
    )
    parser.add_argument(
        "--prefix",
        type=str,
        default="raw",
        help="S3 key prefix (default: 'raw')",
    )
    parser.add_argument(
        "--profile",
        type=str,
        default=os.getenv("AWS_PROFILE"),
        help="AWS CLI profile name (default: $AWS_PROFILE)",
    )
    parser.add_argument(
        "--partition-date",
        type=str,
        default=None,
        help="Optional YYYY-MM-DD override for S3 date partition.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate local files and generate manifest.json without calling AWS S3.",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify S3 object sizes and ETags (or local files under --dry-run) against manifest.json.",
    )
    return parser.parse_args(argv)


def print_manifest_summary(manifest: Dict[str, Any], manifest_path: Path, dry_run: bool) -> None:
    """Print clean verification summary of manifest contents."""
    mode = "DRY-RUN" if dry_run else "LIVE-S3"
    print("=" * 78)
    print(f"S3 Manifest Summary [{mode}] -> {manifest_path}")
    print("=" * 78)
    for batch in manifest["batches"]:
        print(
            f"[{batch['batch_id']}] (source={batch['source_folder']}, date={batch['partition_date']}) "
            f"files={batch['file_count']}, rows={batch['total_rows']:,}, bytes={batch['total_bytes']:,}"
        )
        for entry in batch["files"]:
            print(
                f"    - {entry['file_name']:<22} rows={entry['row_count']:>7,}  "
                f"sha256={entry['sha256'][:16]}...  -> {entry['s3_uri']}"
            )
    print("-" * 78)
    print(
        f"Totals: batches={manifest['total_batches']}, "
        f"files={manifest['total_files']}, "
        f"rows={manifest['total_rows']:,}, "
        f"bytes={manifest['total_bytes']:,}"
    )
    print("=" * 78)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    manifest = build_manifest(
        raw_dir=args.raw_dir,
        bucket=args.bucket,
        prefix=args.prefix,
        partition_date_override=args.partition_date,
    )
    write_manifest(manifest, args.manifest_path)
    print_manifest_summary(manifest, args.manifest_path, dry_run=args.dry_run)

    if args.dry_run:
        local_errors = verify_local_against_manifest(manifest, args.raw_dir)
        if local_errors:
            for err in local_errors:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        print("DRY-RUN verification passed: all local files validated and manifest.json written.")
        return 0

    s3_client = create_s3_client(profile_name=args.profile)
    uploaded_count = upload_to_s3(manifest, args.raw_dir, args.manifest_path, s3_client)
    print(f"Uploaded {uploaded_count} CSV objects + manifest.json to s3://{args.bucket}/{args.prefix.strip('/')}/")

    if args.verify:
        s3_errors = verify_s3_against_manifest(manifest, s3_client)
        if s3_errors:
            for err in s3_errors:
                print(f"ERROR: {err}", file=sys.stderr)
            return 1
        print(f"S3 verification passed: {manifest['total_files']} objects matched size & ETag.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
