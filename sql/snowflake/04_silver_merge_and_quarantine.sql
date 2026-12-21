-- ============================================================================
-- Module 3B: Quarantine Isolation, Stream Staging, and Idempotent Silver MERGE
-- Target Database : PAYMENT_LEDGER_DB
-- Target Warehouse: PAYMENT_LEDGER_WH
--
-- Architecture:
--   1. Transient staging tables capture RAW stream deltas once per run.
--   2. Validation rules route malformed records, null keys, non-positive
--      gross amounts, and MDR fee discrepancies into QUARANTINE.* tables.
--   3. Deduplicated valid records are idempotently merged into SILVER.* tables
--      via AUDIT.SP_RUN_SILVER_ELT(), handling duplicate gateway callbacks,
--      late-arriving T+1/T+2 settlements, and post-settlement reversals.
-- ============================================================================

USE WAREHOUSE PAYMENT_LEDGER_WH;
USE DATABASE PAYMENT_LEDGER_DB;

-- ----------------------------------------------------------------------------
-- 1. Transient Stream Staging Tables (Schema: PAYMENT_LEDGER_DB.SILVER)
-- ----------------------------------------------------------------------------
CREATE TRANSIENT TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.stg_raw_merchants (
    merchant_id            VARCHAR(32),
    merchant_name          VARCHAR(150),
    mcc_code               VARCHAR(10),
    settlement_currency    VARCHAR(3),
    contracted_mdr_rate    DECIMAL(6,4),
    tax_rate_on_fee        DECIMAL(6,4),
    settlement_cycle_days  INTEGER,
    status                 VARCHAR(20),
    created_at             TIMESTAMP_NTZ,
    updated_at             TIMESTAMP_NTZ,
    source_file_name       VARCHAR(512),
    batch_id               VARCHAR(64),
    loaded_at              TIMESTAMP_NTZ
);

CREATE TRANSIENT TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders (
    order_id         VARCHAR(40),
    merchant_id      VARCHAR(32),
    customer_id      VARCHAR(40),
    payment_method   VARCHAR(24),
    currency         VARCHAR(3),
    gross_amount     DECIMAL(18,2),
    order_status     VARCHAR(24),
    order_timestamp  TIMESTAMP_NTZ,
    created_at       TIMESTAMP_NTZ,
    updated_at       TIMESTAMP_NTZ,
    source_file_name VARCHAR(512),
    batch_id         VARCHAR(64),
    loaded_at        TIMESTAMP_NTZ
);

CREATE TRANSIENT TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.stg_raw_gateway_captures (
    capture_id            VARCHAR(48),
    order_id              VARCHAR(40),
    gateway_name          VARCHAR(32),
    gateway_txn_id        VARCHAR(64),
    captured_amount       DECIMAL(18,2),
    gateway_fee_amount    DECIMAL(18,2),
    capture_status        VARCHAR(24),
    is_duplicate_callback BOOLEAN,
    callback_received_at  TIMESTAMP_NTZ,
    created_at            TIMESTAMP_NTZ,
    updated_at            TIMESTAMP_NTZ,
    source_file_name      VARCHAR(512),
    batch_id              VARCHAR(64),
    loaded_at             TIMESTAMP_NTZ
);

CREATE TRANSIENT TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements (
    settlement_id       VARCHAR(48),
    order_id            VARCHAR(40),
    capture_id          VARCHAR(48),
    settlement_batch_id VARCHAR(40),
    settlement_type     VARCHAR(24),
    gross_amount        DECIMAL(18,2),
    fee_amount          DECIMAL(18,2),
    tax_amount          DECIMAL(18,2),
    net_settled         DECIMAL(18,2),
    settlement_lag_days INTEGER,
    settlement_date     DATE,
    settled_at          TIMESTAMP_NTZ,
    created_at          TIMESTAMP_NTZ,
    updated_at          TIMESTAMP_NTZ,
    source_file_name    VARCHAR(512),
    batch_id            VARCHAR(64),
    loaded_at           TIMESTAMP_NTZ
);

-- ----------------------------------------------------------------------------
-- 2. QUARANTINE Tables (Schema: PAYMENT_LEDGER_DB.QUARANTINE)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.QUARANTINE.q_merchants (
    merchant_id            VARCHAR(32),
    merchant_name          VARCHAR(150),
    mcc_code               VARCHAR(10),
    settlement_currency    VARCHAR(3),
    contracted_mdr_rate    DECIMAL(6,4),
    tax_rate_on_fee        DECIMAL(6,4),
    settlement_cycle_days  INTEGER,
    status                 VARCHAR(20),
    created_at             TIMESTAMP_NTZ,
    updated_at             TIMESTAMP_NTZ,
    source_file_name       VARCHAR(512),
    batch_id               VARCHAR(64),
    rejection_reason       VARCHAR(256) NOT NULL,
    quarantined_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.QUARANTINE.q_payment_orders (
    order_id         VARCHAR(40),
    merchant_id      VARCHAR(32),
    customer_id      VARCHAR(40),
    payment_method   VARCHAR(24),
    currency         VARCHAR(3),
    gross_amount     DECIMAL(18,2),
    order_status     VARCHAR(24),
    order_timestamp  TIMESTAMP_NTZ,
    created_at       TIMESTAMP_NTZ,
    updated_at       TIMESTAMP_NTZ,
    source_file_name VARCHAR(512),
    batch_id         VARCHAR(64),
    rejection_reason VARCHAR(256) NOT NULL,
    quarantined_at   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.QUARANTINE.q_gateway_captures (
    capture_id            VARCHAR(48),
    order_id              VARCHAR(40),
    gateway_name          VARCHAR(32),
    gateway_txn_id        VARCHAR(64),
    captured_amount       DECIMAL(18,2),
    gateway_fee_amount    DECIMAL(18,2),
    capture_status        VARCHAR(24),
    is_duplicate_callback BOOLEAN,
    callback_received_at  TIMESTAMP_NTZ,
    created_at            TIMESTAMP_NTZ,
    updated_at            TIMESTAMP_NTZ,
    source_file_name      VARCHAR(512),
    batch_id              VARCHAR(64),
    rejection_reason      VARCHAR(256) NOT NULL,
    quarantined_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.QUARANTINE.q_bank_settlements (
    settlement_id       VARCHAR(48),
    order_id            VARCHAR(40),
    capture_id          VARCHAR(48),
    settlement_batch_id VARCHAR(40),
    settlement_type     VARCHAR(24),
    gross_amount        DECIMAL(18,2),
    fee_amount          DECIMAL(18,2),
    tax_amount          DECIMAL(18,2),
    net_settled         DECIMAL(18,2),
    expected_net        DECIMAL(18,2),
    variance_amount     DECIMAL(18,2),
    settlement_lag_days INTEGER,
    settlement_date     DATE,
    settled_at          TIMESTAMP_NTZ,
    created_at          TIMESTAMP_NTZ,
    updated_at          TIMESTAMP_NTZ,
    source_file_name    VARCHAR(512),
    batch_id            VARCHAR(64),
    rejection_reason    VARCHAR(256) NOT NULL,
    quarantined_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ----------------------------------------------------------------------------
-- 3. SILVER Conformed Tables (Schema: PAYMENT_LEDGER_DB.SILVER)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.dim_merchants_base (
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
    batch_id               VARCHAR(64),
    silver_updated_at      TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_dim_merchants_base PRIMARY KEY (merchant_id)
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.fct_orders (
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
    batch_id         VARCHAR(64),
    silver_updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_fct_orders PRIMARY KEY (order_id)
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.fct_gateway_captures (
    capture_id            VARCHAR(48)    NOT NULL,
    order_id              VARCHAR(40)    NOT NULL,
    gateway_name          VARCHAR(32)    NOT NULL,
    gateway_txn_id        VARCHAR(64)    NOT NULL,
    captured_amount       DECIMAL(18,2)  NOT NULL,
    gateway_fee_amount    DECIMAL(18,2)  NOT NULL,
    capture_status        VARCHAR(24)    NOT NULL,
    callback_received_at  TIMESTAMP_NTZ  NOT NULL,
    created_at            TIMESTAMP_NTZ  NOT NULL,
    updated_at            TIMESTAMP_NTZ  NOT NULL,
    batch_id              VARCHAR(64),
    silver_updated_at     TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_fct_gateway_captures PRIMARY KEY (gateway_txn_id)
);

CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.fct_bank_settlements (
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
    batch_id            VARCHAR(64),
    silver_updated_at   TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_fct_bank_settlements PRIMARY KEY (settlement_id)
);

-- ----------------------------------------------------------------------------
-- 4. Stored Procedure: AUDIT.SP_RUN_SILVER_ELT()
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE PAYMENT_LEDGER_DB.AUDIT.SP_RUN_SILVER_ELT()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_run_id        VARCHAR DEFAULT UUID_STRING();
    v_started_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP();
    v_orders_cnt    NUMBER DEFAULT 0;
    v_matched_cnt   NUMBER DEFAULT 0;
    v_dups_cnt      NUMBER DEFAULT 0;
    v_mdr_disc_cnt  NUMBER DEFAULT 0;
    v_delayed_cnt   NUMBER DEFAULT 0;
    v_reversal_cnt  NUMBER DEFAULT 0;
    v_q_merchants   NUMBER DEFAULT 0;
    v_q_orders      NUMBER DEFAULT 0;
    v_q_captures    NUMBER DEFAULT 0;
    v_q_settlements NUMBER DEFAULT 0;
    v_quar_cnt      NUMBER DEFAULT 0;
    v_variance_amt  DECIMAL(18,2) DEFAULT 0.00;
BEGIN
    BEGIN TRANSACTION;

    -- Step 1: Materialize all 4 append-only streams into transient staging tables once
    DELETE FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_merchants;
    INSERT INTO PAYMENT_LEDGER_DB.SILVER.stg_raw_merchants
    SELECT
        merchant_id, merchant_name, mcc_code, settlement_currency,
        contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
        status, created_at, updated_at,
        source_file_name, batch_id, loaded_at
    FROM PAYMENT_LEDGER_DB.RAW.raw_merchants_stream;

    DELETE FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders;
    INSERT INTO PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders
    SELECT
        order_id, merchant_id, customer_id, payment_method,
        currency, gross_amount, order_status, order_timestamp,
        created_at, updated_at,
        source_file_name, batch_id, loaded_at
    FROM PAYMENT_LEDGER_DB.RAW.raw_payment_orders_stream;

    DELETE FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_gateway_captures;
    INSERT INTO PAYMENT_LEDGER_DB.SILVER.stg_raw_gateway_captures
    SELECT
        capture_id, order_id, gateway_name, gateway_txn_id,
        captured_amount, gateway_fee_amount, capture_status,
        is_duplicate_callback, callback_received_at, created_at, updated_at,
        source_file_name, batch_id, loaded_at
    FROM PAYMENT_LEDGER_DB.RAW.raw_gateway_captures_stream;

    DELETE FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements;
    INSERT INTO PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
    SELECT
        settlement_id, order_id, capture_id, settlement_batch_id,
        settlement_type, gross_amount, fee_amount, tax_amount,
        net_settled, settlement_lag_days, settlement_date,
        settled_at, created_at, updated_at,
        source_file_name, batch_id, loaded_at
    FROM PAYMENT_LEDGER_DB.RAW.raw_bank_settlements_stream;

    -- Step 2: Route invalid / malformed / discrepant rows into QUARANTINE
    INSERT INTO PAYMENT_LEDGER_DB.QUARANTINE.q_merchants (
        merchant_id, merchant_name, mcc_code, settlement_currency,
        contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
        status, created_at, updated_at, source_file_name, batch_id, rejection_reason
    )
    SELECT
        merchant_id, merchant_name, mcc_code, settlement_currency,
        contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
        status, created_at, updated_at, source_file_name, batch_id,
        CASE
            WHEN merchant_id IS NULL OR TRIM(merchant_id) = '' THEN 'NULL_KEY_MERCHANT_ID'
            WHEN merchant_name IS NULL OR TRIM(merchant_name) = '' THEN 'MALFORMED_MERCHANT_NAME'
            WHEN contracted_mdr_rate IS NULL OR contracted_mdr_rate < 0 OR contracted_mdr_rate >= 1 THEN 'INVALID_MDR_RATE'
            ELSE 'MALFORMED_MERCHANT_ROW'
        END AS rejection_reason
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_merchants
    WHERE merchant_id IS NULL
       OR TRIM(merchant_id) = ''
       OR merchant_name IS NULL
       OR TRIM(merchant_name) = ''
       OR contracted_mdr_rate IS NULL
       OR contracted_mdr_rate < 0
       OR contracted_mdr_rate >= 1;

    INSERT INTO PAYMENT_LEDGER_DB.QUARANTINE.q_payment_orders (
        order_id, merchant_id, customer_id, payment_method,
        currency, gross_amount, order_status, order_timestamp,
        created_at, updated_at, source_file_name, batch_id, rejection_reason
    )
    SELECT
        order_id, merchant_id, customer_id, payment_method,
        currency, gross_amount, order_status, order_timestamp,
        created_at, updated_at, source_file_name, batch_id,
        CASE
            WHEN order_id IS NULL OR TRIM(order_id) = '' THEN 'NULL_KEY_ORDER_ID'
            WHEN merchant_id IS NULL OR TRIM(merchant_id) = '' THEN 'NULL_KEY_MERCHANT_ID'
            WHEN customer_id IS NULL OR TRIM(customer_id) = '' THEN 'NULL_KEY_CUSTOMER_ID'
            WHEN gross_amount IS NULL OR gross_amount <= 0 THEN 'NON_POSITIVE_GROSS_AMOUNT'
            ELSE 'MALFORMED_ORDER_ROW'
        END AS rejection_reason
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders
    WHERE order_id IS NULL
       OR TRIM(order_id) = ''
       OR merchant_id IS NULL
       OR TRIM(merchant_id) = ''
       OR customer_id IS NULL
       OR TRIM(customer_id) = ''
       OR gross_amount IS NULL
       OR gross_amount <= 0
       OR order_timestamp IS NULL;

    INSERT INTO PAYMENT_LEDGER_DB.QUARANTINE.q_gateway_captures (
        capture_id, order_id, gateway_name, gateway_txn_id,
        captured_amount, gateway_fee_amount, capture_status,
        is_duplicate_callback, callback_received_at, created_at, updated_at,
        source_file_name, batch_id, rejection_reason
    )
    SELECT
        capture_id, order_id, gateway_name, gateway_txn_id,
        captured_amount, gateway_fee_amount, capture_status,
        is_duplicate_callback, callback_received_at, created_at, updated_at,
        source_file_name, batch_id,
        CASE
            WHEN capture_id IS NULL OR TRIM(capture_id) = '' THEN 'NULL_KEY_CAPTURE_ID'
            WHEN order_id IS NULL OR TRIM(order_id) = '' THEN 'NULL_KEY_ORDER_ID'
            WHEN gateway_txn_id IS NULL OR TRIM(gateway_txn_id) = '' THEN 'NULL_KEY_GATEWAY_TXN_ID'
            WHEN captured_amount IS NULL OR captured_amount < 0 OR gateway_fee_amount IS NULL OR gateway_fee_amount < 0 THEN 'NEGATIVE_CAPTURE_AMOUNT'
            ELSE 'MALFORMED_CAPTURE_ROW'
        END AS rejection_reason
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_gateway_captures
    WHERE capture_id IS NULL
       OR TRIM(capture_id) = ''
       OR order_id IS NULL
       OR TRIM(order_id) = ''
       OR gateway_txn_id IS NULL
       OR TRIM(gateway_txn_id) = ''
       OR captured_amount IS NULL
       OR captured_amount < 0
       OR gateway_fee_amount IS NULL
       OR gateway_fee_amount < 0;

    INSERT INTO PAYMENT_LEDGER_DB.QUARANTINE.q_bank_settlements (
        settlement_id, order_id, capture_id, settlement_batch_id,
        settlement_type, gross_amount, fee_amount, tax_amount,
        net_settled, expected_net, variance_amount, settlement_lag_days,
        settlement_date, settled_at, created_at, updated_at,
        source_file_name, batch_id, rejection_reason
    )
    SELECT
        settlement_id, order_id, capture_id, settlement_batch_id,
        settlement_type, gross_amount, fee_amount, tax_amount,
        net_settled,
        CAST(gross_amount - fee_amount - tax_amount AS DECIMAL(18,2)) AS expected_net,
        CAST(net_settled - (gross_amount - fee_amount - tax_amount) AS DECIMAL(18,2)) AS variance_amount,
        settlement_lag_days, settlement_date, settled_at, created_at, updated_at,
        source_file_name, batch_id,
        CASE
            WHEN settlement_id IS NULL OR TRIM(settlement_id) = '' THEN 'NULL_KEY_SETTLEMENT_ID'
            WHEN order_id IS NULL OR TRIM(order_id) = '' THEN 'NULL_KEY_ORDER_ID'
            WHEN capture_id IS NULL OR TRIM(capture_id) = '' THEN 'NULL_KEY_CAPTURE_ID'
            WHEN gross_amount IS NULL OR fee_amount IS NULL OR tax_amount IS NULL OR net_settled IS NULL THEN 'NULL_MONETARY_AMOUNT'
            WHEN settlement_type = 'SETTLEMENT' AND gross_amount <= 0 THEN 'NON_POSITIVE_SETTLEMENT_GROSS'
            WHEN net_settled <> (gross_amount - fee_amount - tax_amount) THEN 'SETTLEMENT_NET_VARIANCE'
            ELSE 'MALFORMED_SETTLEMENT_ROW'
        END AS rejection_reason
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
    WHERE settlement_id IS NULL
       OR TRIM(settlement_id) = ''
       OR order_id IS NULL
       OR TRIM(order_id) = ''
       OR capture_id IS NULL
       OR TRIM(capture_id) = ''
       OR gross_amount IS NULL
       OR fee_amount IS NULL
       OR tax_amount IS NULL
       OR net_settled IS NULL
       OR (settlement_type = 'SETTLEMENT' AND gross_amount <= 0)
       OR net_settled <> (gross_amount - fee_amount - tax_amount);

    -- Step 3: Idempotent MERGE into SILVER tables
    MERGE INTO PAYMENT_LEDGER_DB.SILVER.dim_merchants_base AS tgt
    USING (
        SELECT
            merchant_id, merchant_name, mcc_code, settlement_currency,
            contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
            status, created_at, updated_at, batch_id
        FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_merchants
        WHERE merchant_id IS NOT NULL
          AND TRIM(merchant_id) <> ''
          AND merchant_name IS NOT NULL
          AND TRIM(merchant_name) <> ''
          AND contracted_mdr_rate >= 0
          AND contracted_mdr_rate < 1
        QUALIFY ROW_NUMBER() OVER (PARTITION BY merchant_id ORDER BY updated_at DESC, loaded_at DESC) = 1
    ) AS src
    ON tgt.merchant_id = src.merchant_id
    WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN
        UPDATE SET
            tgt.merchant_name         = src.merchant_name,
            tgt.mcc_code              = src.mcc_code,
            tgt.settlement_currency   = src.settlement_currency,
            tgt.contracted_mdr_rate   = src.contracted_mdr_rate,
            tgt.tax_rate_on_fee       = src.tax_rate_on_fee,
            tgt.settlement_cycle_days = src.settlement_cycle_days,
            tgt.status                = src.status,
            tgt.updated_at            = src.updated_at,
            tgt.batch_id              = src.batch_id,
            tgt.silver_updated_at     = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
        INSERT (
            merchant_id, merchant_name, mcc_code, settlement_currency,
            contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
            status, created_at, updated_at, batch_id
        )
        VALUES (
            src.merchant_id, src.merchant_name, src.mcc_code, src.settlement_currency,
            src.contracted_mdr_rate, src.tax_rate_on_fee, src.settlement_cycle_days,
            src.status, src.created_at, src.updated_at, src.batch_id
        );

    MERGE INTO PAYMENT_LEDGER_DB.SILVER.fct_orders AS tgt
    USING (
        SELECT
            order_id, merchant_id, customer_id, payment_method,
            currency, gross_amount, order_status, order_timestamp,
            created_at, updated_at, batch_id
        FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders
        WHERE order_id IS NOT NULL
          AND TRIM(order_id) <> ''
          AND merchant_id IS NOT NULL
          AND TRIM(merchant_id) <> ''
          AND customer_id IS NOT NULL
          AND TRIM(customer_id) <> ''
          AND gross_amount > 0
          AND order_timestamp IS NOT NULL
        QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, loaded_at DESC) = 1
    ) AS src
    ON tgt.order_id = src.order_id
    WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN
        UPDATE SET
            tgt.merchant_id       = src.merchant_id,
            tgt.customer_id       = src.customer_id,
            tgt.payment_method    = src.payment_method,
            tgt.currency          = src.currency,
            tgt.gross_amount      = src.gross_amount,
            tgt.order_status      = src.order_status,
            tgt.order_timestamp   = src.order_timestamp,
            tgt.updated_at        = src.updated_at,
            tgt.batch_id          = src.batch_id,
            tgt.silver_updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
        INSERT (
            order_id, merchant_id, customer_id, payment_method,
            currency, gross_amount, order_status, order_timestamp,
            created_at, updated_at, batch_id
        )
        VALUES (
            src.order_id, src.merchant_id, src.customer_id, src.payment_method,
            src.currency, src.gross_amount, src.order_status, src.order_timestamp,
            src.created_at, src.updated_at, src.batch_id
        );

    -- Deduplicate duplicate gateway_txn_id callbacks keeping earliest valid capture
    MERGE INTO PAYMENT_LEDGER_DB.SILVER.fct_gateway_captures AS tgt
    USING (
        SELECT
            capture_id, order_id, gateway_name, gateway_txn_id,
            captured_amount, gateway_fee_amount, capture_status,
            callback_received_at, created_at, updated_at, batch_id
        FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_gateway_captures
        WHERE capture_id IS NOT NULL
          AND TRIM(capture_id) <> ''
          AND order_id IS NOT NULL
          AND TRIM(order_id) <> ''
          AND gateway_txn_id IS NOT NULL
          AND TRIM(gateway_txn_id) <> ''
          AND captured_amount >= 0
          AND gateway_fee_amount >= 0
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY gateway_txn_id
            ORDER BY callback_received_at ASC, capture_id ASC
        ) = 1
    ) AS src
    ON tgt.gateway_txn_id = src.gateway_txn_id
    WHEN MATCHED AND src.callback_received_at < tgt.callback_received_at THEN
        UPDATE SET
            tgt.capture_id           = src.capture_id,
            tgt.order_id             = src.order_id,
            tgt.gateway_name         = src.gateway_name,
            tgt.captured_amount      = src.captured_amount,
            tgt.gateway_fee_amount   = src.gateway_fee_amount,
            tgt.capture_status       = src.capture_status,
            tgt.callback_received_at = src.callback_received_at,
            tgt.updated_at           = src.updated_at,
            tgt.batch_id             = src.batch_id,
            tgt.silver_updated_at    = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
        INSERT (
            capture_id, order_id, gateway_name, gateway_txn_id,
            captured_amount, gateway_fee_amount, capture_status,
            callback_received_at, created_at, updated_at, batch_id
        )
        VALUES (
            src.capture_id, src.order_id, src.gateway_name, src.gateway_txn_id,
            src.captured_amount, src.gateway_fee_amount, src.capture_status,
            src.callback_received_at, src.created_at, src.updated_at, src.batch_id
        );

    -- Merge valid settlements (late T+1/T+2 arrivals + post-settlement reversals)
    MERGE INTO PAYMENT_LEDGER_DB.SILVER.fct_bank_settlements AS tgt
    USING (
        SELECT
            settlement_id, order_id, capture_id, settlement_batch_id,
            settlement_type, gross_amount, fee_amount, tax_amount,
            net_settled, settlement_lag_days, settlement_date,
            settled_at, created_at, updated_at, batch_id
        FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
        WHERE settlement_id IS NOT NULL
          AND TRIM(settlement_id) <> ''
          AND order_id IS NOT NULL
          AND TRIM(order_id) <> ''
          AND capture_id IS NOT NULL
          AND TRIM(capture_id) <> ''
          AND gross_amount IS NOT NULL
          AND fee_amount IS NOT NULL
          AND tax_amount IS NOT NULL
          AND net_settled IS NOT NULL
          AND (settlement_type <> 'SETTLEMENT' OR gross_amount > 0)
          AND net_settled = (gross_amount - fee_amount - tax_amount)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY settlement_id ORDER BY updated_at DESC, loaded_at DESC) = 1
    ) AS src
    ON tgt.settlement_id = src.settlement_id
    WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN
        UPDATE SET
            tgt.order_id            = src.order_id,
            tgt.capture_id          = src.capture_id,
            tgt.settlement_batch_id = src.settlement_batch_id,
            tgt.settlement_type     = src.settlement_type,
            tgt.gross_amount        = src.gross_amount,
            tgt.fee_amount          = src.fee_amount,
            tgt.tax_amount          = src.tax_amount,
            tgt.net_settled         = src.net_settled,
            tgt.settlement_lag_days = src.settlement_lag_days,
            tgt.settlement_date     = src.settlement_date,
            tgt.settled_at          = src.settled_at,
            tgt.updated_at          = src.updated_at,
            tgt.batch_id            = src.batch_id,
            tgt.silver_updated_at   = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
        INSERT (
            settlement_id, order_id, capture_id, settlement_batch_id,
            settlement_type, gross_amount, fee_amount, tax_amount,
            net_settled, settlement_lag_days, settlement_date,
            settled_at, created_at, updated_at, batch_id
        )
        VALUES (
            src.settlement_id, src.order_id, src.capture_id, src.settlement_batch_id,
            src.settlement_type, src.gross_amount, src.fee_amount, src.tax_amount,
            src.net_settled, src.settlement_lag_days, src.settlement_date,
            src.settled_at, src.created_at, src.updated_at, src.batch_id
        );

    -- Step 4: Record batch reconciliation metrics into AUDIT.reconciliation_log
    SELECT COUNT(*) INTO :v_orders_cnt FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders;

    SELECT COUNT(*) INTO :v_matched_cnt
    FROM PAYMENT_LEDGER_DB.SILVER.fct_orders AS o
    INNER JOIN PAYMENT_LEDGER_DB.SILVER.fct_gateway_captures AS c
        ON o.order_id = c.order_id
    INNER JOIN PAYMENT_LEDGER_DB.SILVER.fct_bank_settlements AS s
        ON o.order_id = s.order_id
       AND c.capture_id = s.capture_id
    INNER JOIN (
        SELECT DISTINCT order_id FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders
        UNION
        SELECT DISTINCT order_id FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
    ) AS active_orders
        ON o.order_id = active_orders.order_id
    WHERE s.settlement_type = 'SETTLEMENT'
      AND s.net_settled = (s.gross_amount - s.fee_amount - s.tax_amount);

    SELECT COUNT(*) INTO :v_dups_cnt
    FROM (
        SELECT gateway_txn_id
        FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_gateway_captures
        GROUP BY gateway_txn_id
        HAVING COUNT(*) > 1
    );
    SELECT COUNT(*), COALESCE(SUM(ABS(net_settled - (gross_amount - fee_amount - tax_amount))), 0.00)
    INTO :v_mdr_disc_cnt, :v_variance_amt
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
    WHERE net_settled <> (gross_amount - fee_amount - tax_amount);

    SELECT COUNT(*) INTO :v_delayed_cnt
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
    WHERE settlement_type = 'SETTLEMENT' AND settlement_lag_days IN (1, 2);

    SELECT COUNT(*) INTO :v_reversal_cnt
    FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_bank_settlements
    WHERE settlement_type IN ('REFUND_REVERSAL', 'CHARGEBACK_REVERSAL');

    SELECT COUNT(*) INTO :v_q_merchants
    FROM PAYMENT_LEDGER_DB.QUARANTINE.q_merchants
    WHERE quarantined_at >= :v_started_at;

    SELECT COUNT(*) INTO :v_q_orders
    FROM PAYMENT_LEDGER_DB.QUARANTINE.q_payment_orders
    WHERE quarantined_at >= :v_started_at;

    SELECT COUNT(*) INTO :v_q_captures
    FROM PAYMENT_LEDGER_DB.QUARANTINE.q_gateway_captures
    WHERE quarantined_at >= :v_started_at;

    SELECT COUNT(*) INTO :v_q_settlements
    FROM PAYMENT_LEDGER_DB.QUARANTINE.q_bank_settlements
    WHERE quarantined_at >= :v_started_at;

    v_quar_cnt := v_q_merchants + v_q_orders + v_q_captures + v_q_settlements;

    INSERT INTO PAYMENT_LEDGER_DB.AUDIT.reconciliation_log (
        recon_run_id, batch_id, recon_date, total_orders_checked,
        matched_count, duplicate_callback_count, mdr_discrepancy_count,
        delayed_settlement_count, reversal_count, quarantined_count,
        total_variance_amount, run_status, started_at, completed_at
    )
    VALUES (
        :v_run_id,
        COALESCE((SELECT MAX(batch_id) FROM PAYMENT_LEDGER_DB.SILVER.stg_raw_payment_orders), 'STREAM_BATCH'),
        CURRENT_DATE(),
        :v_orders_cnt,
        :v_matched_cnt,
        :v_dups_cnt,
        :v_mdr_disc_cnt,
        :v_delayed_cnt,
        :v_reversal_cnt,
        :v_quar_cnt,
        :v_variance_amt,
        'SUCCEEDED',
        :v_started_at,
        CURRENT_TIMESTAMP()
    );

    COMMIT;
    RETURN 'SP_RUN_SILVER_ELT succeeded for run_id=' || :v_run_id;
EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;
