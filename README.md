# Payment Ledger Reconciliation Platform

[![Payment Ledger CI](https://github.com/hareeshsandra/Enterprise-Financial-Transaction-Reconciliation-Platform/actions/workflows/ci.yml/badge.svg?branch=Main)](https://github.com/hareeshsandra/Enterprise-Financial-Transaction-Reconciliation-Platform/actions/workflows/ci.yml)

End-to-end 3-way financial ledger reconciliation platform reconciling **Checkout Orders**, **Payment Gateway Captures**, and **Acquiring Bank Settlements** with strict `DECIMAL(18,2)` accounting precision, crash-safe watermark extraction, quarantine isolation, SCD Type 2 merchant fee history, dbt contracted Gold marts, and Snowflake RBAC + dynamic PII masking.

---

## Business Problem

Payment platforms cannot treat checkout, gateway, and bank settlement records as identical 1:1 streams:
- **Duplicate gateway callbacks:** Webhook retries emit multiple `gateway_captures` rows sharing the same `gateway_txn_id`.
- **T+1 / T+2 settlement lag:** Orders captured in one daily batch frequently settle in a subsequent batch window.
- **Settlement net variances (`SETTLEMENT_NET_VARIANCE`):** Acquirer deductions or fee mismatches break `net_settled = gross_amount - fee_amount - tax_amount`.
- **Post-settlement reversals:** Refunds and chargebacks arrive after initial settlement, requiring signed reversal accounting without double-counting original order volume.
- **Point-in-time fee tiers:** Merchant contracted MDR rates change over time (e.g., `MRC-1001` moving from `2.10%` to `2.40%`), so historical transactions must reconcile against the rate active at `order_timestamp`.

---

## Architecture & Data Flow

```text
SQL Server OLTP (PaymentLedgerSource)
  ├─ 01_source_schema.sql          (merchants, payment_orders, gateway_captures, bank_settlements, etl_watermark)
  ├─ 02_cdc_watermark_procs.sql    (two-phase usp_BeginExtract / usp_GetDelta / usp_CommitExtract / usp_AbortExtract)
  └─ 03_load_source_data.sql       (staging BULK INSERT + idempotent MERGE loader)
          │
          ▼  [scripts/extract_sqlserver_to_s3.py  |  offline: scripts/generate_payment_data.py]
          │  [scripts/export_and_upload_s3.py -> SHA-256 + MD5 manifest.json]
AWS S3 Raw Landing Zone (s3://<S3_BUCKET>/raw/date=YYYY-MM-DD/batch_id=<id>/<table>.csv)
          │
          ▼  [03_stage_and_copy_into.sql -> PAYMENT_S3_INT / PAYMENT_S3_STAGE]
Snowflake Warehouse (PAYMENT_LEDGER_DB / PAYMENT_LEDGER_WH)
  ├─ RAW.* + APPEND_ONLY Streams   (02_raw_tables_and_streams.sql)
  ├─ AUDIT.TASK_RUN_SILVER_ELT     (06_streams_and_tasks_dag.sql -> CALL AUDIT.SP_RUN_SILVER_ELT)
  │     ├─ QUARANTINE.q_*          (null keys, non-positive amounts, SETTLEMENT_NET_VARIANCE)
  │     └─ SILVER.*                (deduplicated captures, idempotent MERGEs, reversals)
  ├─ AUDIT.TASK_UPDATE_MERCHANT_SCD2 -> SILVER.merchant_fee_history (05_scd_type2_merchants.sql)
  ├─ dbt GOLD Marts                (fct_payment_settlements, mart_daily_ledger_reconciliation, mart_unreconciled_exceptions)
  └─ Governance                    (07_rbac_and_masking.sql: PAYMENT_ANALYST_RO + AUDIT.MASK_ACCOUNT_TOKEN)
```

---

## Role of Each Technology

**Core Business Logic (SQL-First):**
- **T-SQL (`sql/sql_server/`):** Defines normalized OLTP constraints (`DECIMAL(18,2)`), two-phase watermark-based incremental extraction procedures (application-level `updated_at` watermarks, not native SQL Server CDC), and staging `MERGE` replay.
- **Snowflake SQL (`sql/snowflake/`):** Implements `RAW` landing tables, append-only `STREAM` objects, `COPY INTO` ingestion, `AUDIT.SP_RUN_SILVER_ELT()` quarantine & Silver `MERGE` logic, `SILVER.merchant_fee_history` SCD Type 2 versioning, `TASK` orchestration, and `PAYMENT_ANALYST_RO` RBAC + `AUDIT.MASK_ACCOUNT_TOKEN` dynamic masking.
- **dbt SQL (`dbt/`):** Builds staging views, 3-way point-in-time reconciliation marts, enforced `DECIMAL(18,2)` model contracts, dbt unit tests, and singular accounting balance tests (`gross_amount - expected_fee - tax_amount - net_settled - fee_variance = 0.00`).

**Utility, Connectors & Offline Testing (Python):**
- `scripts/generate_payment_data.py`: Deterministic (`seed=42`) synthetic batch generator (`40` merchants, `80,000` unique orders, `4,800` duplicate callbacks, `28,252` T+1/T+2 settlements, `3,973` net variances, `1,600` reversals, plus `MRC-1001` MDR change in `batch_02_incremental`).
- `scripts/extract_sqlserver_to_s3.py` & `scripts/export_and_upload_s3.py`: Live `pyodbc` → CSV → SHA-256 `manifest.json` → `boto3` S3 uploader/verifier wrappers.
- `tests/` & `DuckDB`: Offline `sqlglot` DDL validation, DuckDB simulation of Silver ELT + SCD2, and `dbt-duckdb` execution in CI.

---

## Quickstart & Local Setup

```powershell
# 1. Create virtual environment and install dependencies
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip install sqlglot

# 2. Generate deterministic initial + 2 incremental batches (git-ignored under data/raw/)
.\.venv\Scripts\python.exe scripts\generate_payment_data.py

# 3. Validate S3 manifest generation offline (no AWS credentials needed)
.\.venv\Scripts\python.exe scripts\export_and_upload_s3.py --dry-run --verify

# 4. Run all Python unit & DuckDB ELT logic tests
.\.venv\Scripts\python.exe -m unittest -v tests\test_module2_cdc_and_manifest.py tests\test_snowflake_ddl_syntax.py tests\test_module3_snowflake_logic.py

# 5. Run dbt against local DuckDB (after copying dbt/profiles.yml.example -> dbt/profiles.yml and seeding local_ledger.duckdb)
cd dbt
..\.venv\Scripts\dbt.exe debug --profiles-dir .
..\.venv\Scripts\dbt.exe build --profiles-dir .
..\.venv\Scripts\dbt.exe test --profiles-dir .
```

For live SQL Server setup (`PaymentLedgerSource`), see [01_source_schema.sql](sql/sql_server/01_source_schema.sql), [02_cdc_watermark_procs.sql](sql/sql_server/02_cdc_watermark_procs.sql), and [03_load_source_data.sql](sql/sql_server/03_load_source_data.sql). For AWS S3 + Snowflake Storage Integration setup (`PAYMENT_S3_INT`), see [aws/s3_and_iam_setup.md](aws/s3_and_iam_setup.md) and [.env.example](.env.example).

---

## Verified Offline vs. Pending Live Cloud Validation

| Component | Verification Status | Evidence / Scope |
| --- | --- | --- |
| Synthetic Generator & Manifest (`data/raw/`) | **Verified Offline** | Deterministic `seed=42`; `40` merchants, `80,000` unique orders, `11` CSVs (`250,645` rows) validated with SHA-256 + MD5 `manifest.json` (`--dry-run --verify`). |
| Local SQL Server (`PaymentLedgerSource`) | **Verified Locally** | Deployed `01_source_schema.sql`, `02_cdc_watermark_procs.sql`, and `03_load_source_data.sql`; loaded `40` / `80,000` / `84,800` / `68,001` rows and smoke-tested `usp_BeginExtract` / `usp_AbortExtract`. |
| Watermark Rollback & Live Extractor Wrapper | **Verified Offline (Mocked)** | `tests/test_module2_cdc_and_manifest.py` verifies incomplete-table abort, row-mismatch rollback, S3 ETag checks, and `extract_sqlserver_to_s3.py` commit/abort flows via DuckDB + mocks. |
| Snowflake DDL (`01`–`07`) | **Verified Offline (`sqlglot`)** | `tests/test_snowflake_ddl_syntax.py` parses all 7 scripts in Snowflake dialect (including inner stored procedure DML) and checks cross-file object alignment. |
| Silver ELT, Quarantine, & SCD Type 2 Logic | **Verified Offline (`DuckDB`)** | `tests/test_module3_snowflake_logic.py` executes against `data/raw/` (`4,800` dups removed, `3,973` `SETTLEMENT_NET_VARIANCE` quarantined, `1,600` reversals, `41` SCD2 rows, `0` drift on re-run). |
| dbt Models, Contracts, & 3-Way Tests | **Verified Offline (`dbt-duckdb`)** | `32/32` `dbt test` (`29` data tests + `3` unit tests) and `40/40` `dbt build` pass with enforced `DECIMAL(18,2)` contracts and `0.00` unexplained ledger variance. |
| AWS S3 Live Upload & Bucket Policy | **Pending Live Cloud** | Live `boto3` upload to S3 and IAM trust policy require AWS account credentials (`aws/s3_and_iam_setup.md`). |
| Snowflake Cloud Runtime (`COPY INTO`, `TASK`, Masking) | **Pending Live Cloud** | Live `PAYMENT_S3_INT` stage load, `TASK` cron execution, and runtime `MASK_ACCOUNT_TOKEN` enforcement require a Snowflake account. |
