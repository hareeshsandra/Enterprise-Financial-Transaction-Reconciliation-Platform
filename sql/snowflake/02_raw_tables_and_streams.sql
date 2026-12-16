-- ============================================================================
-- Module 3A: Snowflake RAW Landing Tables, Audit Tables, and Append-Only Streams
-- Target Database: PAYMENT_LEDGER_DB
-- Note:
--   Column names and types align 1:1 with `data/raw/*/*.csv` and SQL Server
--   `01_source_schema.sql` using strict DECIMAL(18,2) for monetary columns,
--   plus ingestion metadata (`source_file_name`, `batch_id`, `loaded_at`).
-- ============================================================================

USE WAREHOUSE PAYMENT_LEDGER_WH;
USE DATABASE PAYMENT_LEDGER_DB;

-- ----------------------------------------------------------------------------
-- 1. RAW Landing Tables (Schema: PAYMENT_LEDGER_DB.RAW)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_merchants (
    merchant_id            VARCHAR(32)    NOT NULL,
    merchant_name          VARCHAR(150)   NOT NULL,
    mcc_code               VARCHAR(10)    NOT NULL,
    settlement_currency    VARCHAR(3)     NOT NULL,
    contracted_mdr_rate    DECIMAL(6,4)   NOT NULL,
    tax_rate_on_fee        DECIMAL(6,4)   NOT NULL,
    settlement_cycle_days  INTEGER        NOT NULL,
    status                 VARCHAR(20)    NOT NULL,
    created_at             TIMESTAMP_NTZ  NOT NULL,
    updated_at             TIMESTAMP_NTZ  NOT NULL,
    source_file_name       VARCHAR(512),
    batch_id               VARCHAR(64),
    loaded_at              TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_payment_orders (
    order_id         VARCHAR(40)    NOT NULL,
    merchant_id      VARCHAR(32)    NOT NULL,
    customer_id      VARCHAR(40)    NOT NULL,
    payment_method   VARCHAR(24)    NOT NULL,
    currency         VARCHAR(3)     NOT NULL,
    gross_amount     DECIMAL(18,2)  NOT NULL,
    order_status     VARCHAR(24)    NOT NULL,
    order_timestamp  TIMESTAMP_NTZ  NOT NULL,
    created_at       TIMESTAMP_NTZ  NOT NULL,
    updated_at       TIMESTAMP_NTZ  NOT NULL,
    source_file_name VARCHAR(512),
    batch_id         VARCHAR(64),
    loaded_at        TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_gateway_captures (
    capture_id            VARCHAR(48)    NOT NULL,
    order_id              VARCHAR(40)    NOT NULL,
    gateway_name          VARCHAR(32)    NOT NULL,
    gateway_txn_id        VARCHAR(64)    NOT NULL,
    captured_amount       DECIMAL(18,2)  NOT NULL,
    gateway_fee_amount    DECIMAL(18,2)  NOT NULL,
    capture_status        VARCHAR(24)    NOT NULL,
    is_duplicate_callback BOOLEAN        NOT NULL,
    callback_received_at  TIMESTAMP_NTZ  NOT NULL,
    created_at            TIMESTAMP_NTZ  NOT NULL,
    updated_at            TIMESTAMP_NTZ  NOT NULL,
    source_file_name      VARCHAR(512),
    batch_id              VARCHAR(64),
    loaded_at             TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_bank_settlements (
    settlement_id       VARCHAR(48)    NOT NULL,
    order_id            VARCHAR(40)    NOT NULL,
    capture_id          VARCHAR(48)    NOT NULL,
    settlement_batch_id VARCHAR(40)    NOT NULL,
    settlement_type     VARCHAR(24)    NOT NULL,
    gross_amount        DECIMAL(18,2)  NOT NULL,
    fee_amount          DECIMAL(18,2)  NOT NULL,
    tax_amount          DECIMAL(18,2)  NOT NULL,
    net_settled         DECIMAL(18,2)  NOT NULL,
    settlement_lag_days INTEGER        NOT NULL,
    settlement_date     DATE           NOT NULL,
    settled_at          TIMESTAMP_NTZ  NOT NULL,
    created_at          TIMESTAMP_NTZ  NOT NULL,
    updated_at          TIMESTAMP_NTZ  NOT NULL,
    source_file_name    VARCHAR(512),
    batch_id            VARCHAR(64),
    loaded_at           TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

-- ----------------------------------------------------------------------------
-- 2. AUDIT Tables (Schema: PAYMENT_LEDGER_DB.AUDIT)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.AUDIT.load_audit (
    audit_id            NUMBER(38,0)   AUTOINCREMENT START 1 INCREMENT 1,
    target_table        VARCHAR(128)   NOT NULL,
    batch_id            VARCHAR(64),
    file_name           VARCHAR(512)   NOT NULL,
    stage_location      VARCHAR(512),
    load_status         VARCHAR(32)    NOT NULL,
    rows_parsed         NUMBER(38,0)   DEFAULT 0,
    rows_loaded         NUMBER(38,0)   DEFAULT 0,
    error_count         NUMBER(38,0)   DEFAULT 0,
    error_limit         NUMBER(38,0),
    first_error_message VARCHAR(2000),
    last_load_time      TIMESTAMP_NTZ,
    recorded_at         TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.AUDIT.reconciliation_log (
    recon_run_id             VARCHAR(64)    NOT NULL,
    batch_id                 VARCHAR(64)    NOT NULL,
    recon_date               DATE           NOT NULL,
    total_orders_checked     NUMBER(38,0)   NOT NULL,
    matched_count            NUMBER(38,0)   NOT NULL,
    duplicate_callback_count NUMBER(38,0)   NOT NULL,
    mdr_discrepancy_count    NUMBER(38,0)   NOT NULL,
    delayed_settlement_count NUMBER(38,0)   NOT NULL,
    reversal_count           NUMBER(38,0)   NOT NULL,
    quarantined_count        NUMBER(38,0)   NOT NULL,
    total_variance_amount    DECIMAL(18,2)  NOT NULL,
    run_status               VARCHAR(32)    NOT NULL,
    started_at               TIMESTAMP_NTZ  NOT NULL,
    completed_at             TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP()
);

-- ----------------------------------------------------------------------------
-- 3. Append-Only Snowflake Streams on All 4 RAW Tables
-- ----------------------------------------------------------------------------
CREATE STREAM IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_merchants_stream
    ON TABLE PAYMENT_LEDGER_DB.RAW.raw_merchants
    APPEND_ONLY = TRUE;

CREATE STREAM IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_payment_orders_stream
    ON TABLE PAYMENT_LEDGER_DB.RAW.raw_payment_orders
    APPEND_ONLY = TRUE;

CREATE STREAM IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_gateway_captures_stream
    ON TABLE PAYMENT_LEDGER_DB.RAW.raw_gateway_captures
    APPEND_ONLY = TRUE;

CREATE STREAM IF NOT EXISTS PAYMENT_LEDGER_DB.RAW.raw_bank_settlements_stream
    ON TABLE PAYMENT_LEDGER_DB.RAW.raw_bank_settlements
    APPEND_ONLY = TRUE;
