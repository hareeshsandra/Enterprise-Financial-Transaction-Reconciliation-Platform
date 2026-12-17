-- ============================================================================
-- Module 3B: SCD Type 2 Merchant Fee & Settlement Tier History
-- Target Database : PAYMENT_LEDGER_DB
-- Target Warehouse: PAYMENT_LEDGER_WH
--
-- Maintains historical versions in SILVER.merchant_fee_history whenever a
-- merchant's MDR fee rate (`mdr_pct`) or settlement tier (`settlement_tier`)
-- changes, preserving `valid_from`, `valid_to`, and `is_current`.
-- ============================================================================

USE WAREHOUSE PAYMENT_LEDGER_WH;
USE DATABASE PAYMENT_LEDGER_DB;

-- ----------------------------------------------------------------------------
-- 1. SCD Type 2 History Table (Schema: PAYMENT_LEDGER_DB.SILVER)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS PAYMENT_LEDGER_DB.SILVER.merchant_fee_history (
    merchant_sk            NUMBER(38,0)   AUTOINCREMENT START 1 INCREMENT 1,
    merchant_id            VARCHAR(32)    NOT NULL,
    merchant_name          VARCHAR(150)   NOT NULL,
    mcc_code               VARCHAR(10)    NOT NULL,
    settlement_currency    VARCHAR(3)     NOT NULL,
    mdr_pct                DECIMAL(6,4)   NOT NULL,
    tax_rate_on_fee        DECIMAL(6,4)   NOT NULL,
    settlement_cycle_days  INTEGER        NOT NULL,
    settlement_tier        VARCHAR(16)    NOT NULL,
    status                 VARCHAR(20)    NOT NULL,
    valid_from             TIMESTAMP_NTZ  NOT NULL,
    valid_to               TIMESTAMP_NTZ,
    is_current             BOOLEAN        NOT NULL,
    record_hash            VARCHAR(64)    NOT NULL,
    recorded_at            TIMESTAMP_NTZ  DEFAULT CURRENT_TIMESTAMP(),
    CONSTRAINT PK_merchant_fee_history PRIMARY KEY (merchant_sk)
);

-- ----------------------------------------------------------------------------
-- 2. Stored Procedure: AUDIT.SP_SYNC_MERCHANT_SCD2()
-- ----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE PAYMENT_LEDGER_DB.AUDIT.SP_SYNC_MERCHANT_SCD2()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
$$
DECLARE
    v_expired_count NUMBER DEFAULT 0;
    v_inserted_count NUMBER DEFAULT 0;
BEGIN
    BEGIN TRANSACTION;

    -- Step 1: Close out active SCD2 rows where mdr_pct or settlement_tier changed
    MERGE INTO PAYMENT_LEDGER_DB.SILVER.merchant_fee_history AS tgt
    USING (
        SELECT
            merchant_id,
            contracted_mdr_rate AS mdr_pct,
            settlement_cycle_days,
            CASE
                WHEN settlement_cycle_days <= 1 THEN 'T+1_STANDARD'
                ELSE 'T+2_EXTENDED'
            END AS settlement_tier,
            updated_at
        FROM PAYMENT_LEDGER_DB.SILVER.dim_merchants_base
    ) AS src
    ON tgt.merchant_id = src.merchant_id
   AND tgt.is_current = TRUE
    WHEN MATCHED AND (
        tgt.mdr_pct <> src.mdr_pct
        OR tgt.settlement_tier <> src.settlement_tier
    ) THEN
        UPDATE SET
            tgt.valid_to   = src.updated_at,
            tgt.is_current = FALSE;

    v_expired_count := SQLROWCOUNT;

    -- Step 2: Insert initial or new version rows for merchants without an active row
    INSERT INTO PAYMENT_LEDGER_DB.SILVER.merchant_fee_history (
        merchant_id,
        merchant_name,
        mcc_code,
        settlement_currency,
        mdr_pct,
        tax_rate_on_fee,
        settlement_cycle_days,
        settlement_tier,
        status,
        valid_from,
        valid_to,
        is_current,
        record_hash
    )
    SELECT
        src.merchant_id,
        src.merchant_name,
        src.mcc_code,
        src.settlement_currency,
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
        TRUE AS is_current,
        SHA2(
            src.merchant_id || '|' || TO_VARCHAR(src.contracted_mdr_rate) || '|' ||
            CASE WHEN src.settlement_cycle_days <= 1 THEN 'T+1_STANDARD' ELSE 'T+2_EXTENDED' END,
            256
        ) AS record_hash
    FROM PAYMENT_LEDGER_DB.SILVER.dim_merchants_base AS src
    LEFT JOIN PAYMENT_LEDGER_DB.SILVER.merchant_fee_history AS cur
        ON cur.merchant_id = src.merchant_id
       AND cur.is_current = TRUE
    WHERE cur.merchant_id IS NULL;

    v_inserted_count := SQLROWCOUNT;

    COMMIT;
    RETURN 'SP_SYNC_MERCHANT_SCD2 completed: expired=' || :v_expired_count || ', inserted=' || :v_inserted_count;
EXCEPTION
    WHEN OTHER THEN
        ROLLBACK;
        RAISE;
END;
$$;
