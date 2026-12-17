-- ============================================================================
-- Module 3C: Automated Snowflake Streams & Tasks Orchestration DAG
-- Target Database : PAYMENT_LEDGER_DB
-- Target Warehouse: PAYMENT_LEDGER_WH
--
-- DAG Topology:
--   AUDIT.TASK_RUN_SILVER_ELT (5-minute cron, gated by SYSTEM$STREAM_HAS_DATA)
--       └── AFTER -> AUDIT.TASK_UPDATE_MERCHANT_SCD2 (SCD Type 2 history sync)
--
-- Note:
--   Snowflake requires child tasks to be resumed BEFORE their root parent task.
-- ============================================================================

USE WAREHOUSE PAYMENT_LEDGER_WH;
USE DATABASE PAYMENT_LEDGER_DB;

-- ----------------------------------------------------------------------------
-- 1. Root Task: Stream-Gated Silver ELT & Quarantine Execution
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TASK AUDIT.TASK_RUN_SILVER_ELT
    WAREHOUSE = PAYMENT_LEDGER_WH
    SCHEDULE = '5 MINUTE'
    WHEN
        SYSTEM$STREAM_HAS_DATA('RAW.raw_merchants_stream')
        OR SYSTEM$STREAM_HAS_DATA('RAW.raw_payment_orders_stream')
        OR SYSTEM$STREAM_HAS_DATA('RAW.raw_gateway_captures_stream')
        OR SYSTEM$STREAM_HAS_DATA('RAW.raw_bank_settlements_stream')
AS
    CALL AUDIT.SP_RUN_SILVER_ELT();

-- ----------------------------------------------------------------------------
-- 2. Child Task: SCD Type 2 Merchant Fee & Settlement Tier History Sync
-- ----------------------------------------------------------------------------
CREATE OR REPLACE TASK AUDIT.TASK_UPDATE_MERCHANT_SCD2
    WAREHOUSE = PAYMENT_LEDGER_WH
    AFTER AUDIT.TASK_RUN_SILVER_ELT
AS
    CALL AUDIT.SP_SYNC_MERCHANT_SCD2();

-- ----------------------------------------------------------------------------
-- 3. Resume Tasks (Child-First Order Required by Snowflake)
-- ----------------------------------------------------------------------------
ALTER TASK AUDIT.TASK_UPDATE_MERCHANT_SCD2 RESUME;
ALTER TASK AUDIT.TASK_RUN_SILVER_ELT RESUME;
