-- ============================================================================
-- Module 3A: S3 File Format, External Stage, Parameterized COPY INTO, & Audit
-- Target Database : PAYMENT_LEDGER_DB
-- Target Warehouse: PAYMENT_LEDGER_WH
-- ============================================================================

USE WAREHOUSE PAYMENT_LEDGER_WH;
USE DATABASE PAYMENT_LEDGER_DB;
USE SCHEMA RAW;

-- ----------------------------------------------------------------------------
-- 1. CSV File Format & External S3 Stage
-- ----------------------------------------------------------------------------
CREATE OR REPLACE FILE FORMAT PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT
    TYPE = CSV
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('', 'NULL')
    TRIM_SPACE = TRUE
    ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE;

CREATE OR REPLACE STAGE PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
    STORAGE_INTEGRATION = PAYMENT_S3_INT
    URL = 's3://payment-ledger-raw-dev/raw/'
    FILE_FORMAT = PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT;

-- ----------------------------------------------------------------------------
-- 2. Parameterized Batch Variables (override per environment/date as needed)
-- ----------------------------------------------------------------------------
SET batch_initial = 'initial';
SET batch_001     = 'batch_001';
SET batch_002     = 'batch_002';

-- ----------------------------------------------------------------------------
-- 3. COPY INTO: Initial Load (merchants + orders + captures + settlements)
-- ----------------------------------------------------------------------------
COPY INTO PAYMENT_LEDGER_DB.RAW.raw_merchants (
    merchant_id, merchant_name, mcc_code, settlement_currency,
    contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
    status, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7,
        $8, $9, $10,
        METADATA$FILENAME,
        $batch_initial,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=initial/merchants\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_payment_orders (
    order_id, merchant_id, customer_id, payment_method,
    currency, gross_amount, order_status, order_timestamp,
    created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        $9, $10,
        METADATA$FILENAME,
        $batch_initial,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=initial/payment_orders\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_gateway_captures (
    capture_id, order_id, gateway_name, gateway_txn_id,
    captured_amount, gateway_fee_amount, capture_status,
    is_duplicate_callback, callback_received_at, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7,
        $8, $9, $10, $11,
        METADATA$FILENAME,
        $batch_initial,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=initial/gateway_captures\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_bank_settlements (
    settlement_id, order_id, capture_id, settlement_batch_id,
    settlement_type, gross_amount, fee_amount, tax_amount,
    net_settled, settlement_lag_days, settlement_date,
    settled_at, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        $9, $10, $11,
        $12, $13, $14,
        METADATA$FILENAME,
        $batch_initial,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=initial/bank_settlements\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

-- ----------------------------------------------------------------------------
-- 4. COPY INTO: Incremental batch_001
-- ----------------------------------------------------------------------------
COPY INTO PAYMENT_LEDGER_DB.RAW.raw_payment_orders (
    order_id, merchant_id, customer_id, payment_method,
    currency, gross_amount, order_status, order_timestamp,
    created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        $9, $10,
        METADATA$FILENAME,
        $batch_001,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_001/payment_orders\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_gateway_captures (
    capture_id, order_id, gateway_name, gateway_txn_id,
    captured_amount, gateway_fee_amount, capture_status,
    is_duplicate_callback, callback_received_at, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7,
        $8, $9, $10, $11,
        METADATA$FILENAME,
        $batch_001,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_001/gateway_captures\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_bank_settlements (
    settlement_id, order_id, capture_id, settlement_batch_id,
    settlement_type, gross_amount, fee_amount, tax_amount,
    net_settled, settlement_lag_days, settlement_date,
    settled_at, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        $9, $10, $11,
        $12, $13, $14,
        METADATA$FILENAME,
        $batch_001,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_001/bank_settlements\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

-- ----------------------------------------------------------------------------
-- 5. COPY INTO: Incremental batch_002
-- ----------------------------------------------------------------------------
COPY INTO PAYMENT_LEDGER_DB.RAW.raw_merchants (
    merchant_id, merchant_name, mcc_code, settlement_currency,
    contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
    status, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7,
        $8, $9, $10,
        METADATA$FILENAME,
        $batch_002,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_002/merchants\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_payment_orders (
    order_id, merchant_id, customer_id, payment_method,
    currency, gross_amount, order_status, order_timestamp,
    created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        $9, $10,
        METADATA$FILENAME,
        $batch_002,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_002/payment_orders\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_gateway_captures (
    capture_id, order_id, gateway_name, gateway_txn_id,
    captured_amount, gateway_fee_amount, capture_status,
    is_duplicate_callback, callback_received_at, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7,
        $8, $9, $10, $11,
        METADATA$FILENAME,
        $batch_002,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_002/gateway_captures\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

COPY INTO PAYMENT_LEDGER_DB.RAW.raw_bank_settlements (
    settlement_id, order_id, capture_id, settlement_batch_id,
    settlement_type, gross_amount, fee_amount, tax_amount,
    net_settled, settlement_lag_days, settlement_date,
    settled_at, created_at, updated_at,
    source_file_name, batch_id, loaded_at
)
FROM (
    SELECT
        $1, $2, $3, $4,
        $5, $6, $7, $8,
        $9, $10, $11,
        $12, $13, $14,
        METADATA$FILENAME,
        $batch_002,
        CURRENT_TIMESTAMP()
    FROM @PAYMENT_LEDGER_DB.RAW.PAYMENT_S3_STAGE
)
PATTERN = '.*batch_id=batch_002/bank_settlements\\.csv'
FILE_FORMAT = (FORMAT_NAME = 'PAYMENT_LEDGER_DB.RAW.CSV_PAYMENT_FORMAT')
ON_ERROR = 'CONTINUE';

-- ----------------------------------------------------------------------------
-- 6. Audit Query: Capture COPY_HISTORY into AUDIT.load_audit
-- ----------------------------------------------------------------------------
INSERT INTO PAYMENT_LEDGER_DB.AUDIT.load_audit (
    target_table,
    batch_id,
    file_name,
    stage_location,
    load_status,
    rows_parsed,
    rows_loaded,
    error_count,
    error_limit,
    first_error_message,
    last_load_time
)
SELECT
    TABLE_NAME AS target_table,
    REGEXP_SUBSTR(FILE_NAME, 'batch_id=([^/]+)', 1, 1, 'e', 1) AS batch_id,
    FILE_NAME AS file_name,
    STAGE_LOCATION AS stage_location,
    STATUS AS load_status,
    ROW_PARSED AS rows_parsed,
    ROW_COUNT AS rows_loaded,
    ERROR_COUNT AS error_count,
    ERROR_LIMIT AS error_limit,
    FIRST_ERROR_MESSAGE AS first_error_message,
    LAST_LOAD_TIME AS last_load_time
FROM TABLE(
    PAYMENT_LEDGER_DB.INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'PAYMENT_LEDGER_DB.RAW.RAW_PAYMENT_ORDERS',
        START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())
    )
)
UNION ALL
SELECT
    TABLE_NAME AS target_table,
    REGEXP_SUBSTR(FILE_NAME, 'batch_id=([^/]+)', 1, 1, 'e', 1) AS batch_id,
    FILE_NAME AS file_name,
    STAGE_LOCATION AS stage_location,
    STATUS AS load_status,
    ROW_PARSED AS rows_parsed,
    ROW_COUNT AS rows_loaded,
    ERROR_COUNT AS error_count,
    ERROR_LIMIT AS error_limit,
    FIRST_ERROR_MESSAGE AS first_error_message,
    LAST_LOAD_TIME AS last_load_time
FROM TABLE(
    PAYMENT_LEDGER_DB.INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'PAYMENT_LEDGER_DB.RAW.RAW_MERCHANTS',
        START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())
    )
)
UNION ALL
SELECT
    TABLE_NAME AS target_table,
    REGEXP_SUBSTR(FILE_NAME, 'batch_id=([^/]+)', 1, 1, 'e', 1) AS batch_id,
    FILE_NAME AS file_name,
    STAGE_LOCATION AS stage_location,
    STATUS AS load_status,
    ROW_PARSED AS rows_parsed,
    ROW_COUNT AS rows_loaded,
    ERROR_COUNT AS error_count,
    ERROR_LIMIT AS error_limit,
    FIRST_ERROR_MESSAGE AS first_error_message,
    LAST_LOAD_TIME AS last_load_time
FROM TABLE(
    PAYMENT_LEDGER_DB.INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'PAYMENT_LEDGER_DB.RAW.RAW_GATEWAY_CAPTURES',
        START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())
    )
)
UNION ALL
SELECT
    TABLE_NAME AS target_table,
    REGEXP_SUBSTR(FILE_NAME, 'batch_id=([^/]+)', 1, 1, 'e', 1) AS batch_id,
    FILE_NAME AS file_name,
    STAGE_LOCATION AS stage_location,
    STATUS AS load_status,
    ROW_PARSED AS rows_parsed,
    ROW_COUNT AS rows_loaded,
    ERROR_COUNT AS error_count,
    ERROR_LIMIT AS error_limit,
    FIRST_ERROR_MESSAGE AS first_error_message,
    LAST_LOAD_TIME AS last_load_time
FROM TABLE(
    PAYMENT_LEDGER_DB.INFORMATION_SCHEMA.COPY_HISTORY(
        TABLE_NAME => 'PAYMENT_LEDGER_DB.RAW.RAW_BANK_SETTLEMENTS',
        START_TIME => DATEADD('hour', -24, CURRENT_TIMESTAMP())
    )
);
