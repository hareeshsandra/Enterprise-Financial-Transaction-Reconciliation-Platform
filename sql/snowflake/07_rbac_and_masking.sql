-- ============================================================================
-- Module 5B: Snowflake Least-Privilege RBAC & Dynamic PII Masking
-- Target Database : PAYMENT_LEDGER_DB
-- Target Warehouse: PAYMENT_LEDGER_WH
--
-- Governance Controls:
--   1. Role PAYMENT_ANALYST_RO: read-only access strictly scoped to GOLD
--      marts (zero grants on RAW, SILVER, QUARANTINE, or AUDIT).
--   2. Masking Policy AUDIT.MASK_ACCOUNT_TOKEN: reveals full sensitive
--      customer/gateway tokens only to ACCOUNTADMIN and PAYMENT_RECON_ENGINEER;
--      masks values as '****' + last 4 characters for PAYMENT_ANALYST_RO and
--      all other roles.
-- ============================================================================

USE WAREHOUSE PAYMENT_LEDGER_WH;
USE DATABASE PAYMENT_LEDGER_DB;

-- ----------------------------------------------------------------------------
-- 1. Read-Only Analyst Role (Strictly Scoped to GOLD)
-- ----------------------------------------------------------------------------
CREATE ROLE IF NOT EXISTS PAYMENT_ANALYST_RO;

GRANT USAGE ON WAREHOUSE PAYMENT_LEDGER_WH TO ROLE PAYMENT_ANALYST_RO;
GRANT USAGE ON DATABASE PAYMENT_LEDGER_DB TO ROLE PAYMENT_ANALYST_RO;
GRANT USAGE ON SCHEMA PAYMENT_LEDGER_DB.GOLD TO ROLE PAYMENT_ANALYST_RO;

GRANT SELECT ON ALL TABLES IN SCHEMA PAYMENT_LEDGER_DB.GOLD TO ROLE PAYMENT_ANALYST_RO;
GRANT SELECT ON FUTURE TABLES IN SCHEMA PAYMENT_LEDGER_DB.GOLD TO ROLE PAYMENT_ANALYST_RO;
GRANT SELECT ON ALL VIEWS IN SCHEMA PAYMENT_LEDGER_DB.GOLD TO ROLE PAYMENT_ANALYST_RO;
GRANT SELECT ON FUTURE VIEWS IN SCHEMA PAYMENT_LEDGER_DB.GOLD TO ROLE PAYMENT_ANALYST_RO;

-- ----------------------------------------------------------------------------
-- 2. Dynamic Masking Policy: AUDIT.MASK_ACCOUNT_TOKEN
-- ----------------------------------------------------------------------------
CREATE OR REPLACE MASKING POLICY PAYMENT_LEDGER_DB.AUDIT.MASK_ACCOUNT_TOKEN
AS (val VARCHAR) RETURNS VARCHAR ->
    CASE
        WHEN CURRENT_ROLE() IN ('ACCOUNTADMIN', 'PAYMENT_RECON_ENGINEER') THEN val
        WHEN val IS NULL THEN NULL
        WHEN LENGTH(val) <= 4 THEN '****'
        ELSE '****' || RIGHT(val, 4)
    END;

-- ----------------------------------------------------------------------------
-- 3. Attach Masking Policy to Sensitive Identifier / Token Columns
-- ----------------------------------------------------------------------------
ALTER TABLE PAYMENT_LEDGER_DB.SILVER.fct_orders
    MODIFY COLUMN customer_id
    SET MASKING POLICY PAYMENT_LEDGER_DB.AUDIT.MASK_ACCOUNT_TOKEN;

ALTER TABLE PAYMENT_LEDGER_DB.SILVER.fct_gateway_captures
    MODIFY COLUMN gateway_txn_id
    SET MASKING POLICY PAYMENT_LEDGER_DB.AUDIT.MASK_ACCOUNT_TOKEN;

ALTER TABLE PAYMENT_LEDGER_DB.GOLD.fct_payment_settlements
    MODIFY COLUMN gateway_txn_id
    SET MASKING POLICY PAYMENT_LEDGER_DB.AUDIT.MASK_ACCOUNT_TOKEN;
