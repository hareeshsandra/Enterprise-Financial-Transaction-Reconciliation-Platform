-- ============================================================================
-- Module 2 Addendum: SQL Server OLTP Source Bulk Loader & Incremental Replay
-- Target Database: PaymentLedgerSource
--
-- Usage:
--   sqlcmd -S localhost -d PaymentLedgerSource -E -C -b `
--     -v DATA_DIR="C:\Projects\Payment-Ledger-Reconciliation-Platform\data\raw" RELOAD=1 `
--     -i sql\sql_server\03_load_source_data.sql
--
-- Supports both folder layouts under $(DATA_DIR):
--   - batch_00_initial / batch_01_incremental / batch_02_incremental
--   - initial / incremental\batch_001 / incremental\batch_002
-- ============================================================================

USE PaymentLedgerSource;
GO

SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @data_dir NVARCHAR(500) = N'$(DATA_DIR)';
DECLARE @reload   INT           = COALESCE(TRY_CAST(NULLIF(N'$(RELOAD)', N'$' + N'(RELOAD)') AS INT), 0);

IF @data_dir IS NULL OR LTRIM(RTRIM(@data_dir)) = N'' OR @data_dir = (N'$' + N'(DATA_DIR)')
    THROW 51001, 'sqlcmd variable $(DATA_DIR) must be provided.', 1;

-- Normalize trailing backslash
IF RIGHT(@data_dir, 1) IN (N'\', N'/')
    SET @data_dir = LEFT(@data_dir, LEN(@data_dir) - 1);

-- ----------------------------------------------------------------------------
-- 1. Optional Atomic Reset (RELOAD = 1) in child-to-parent FK order
-- ----------------------------------------------------------------------------
IF @reload = 1
BEGIN
    PRINT 'RELOAD=1 detected: clearing business tables and resetting dbo.etl_watermark...';
    BEGIN TRAN;

        DELETE FROM dbo.bank_settlements;
        DELETE FROM dbo.gateway_captures;
        DELETE FROM dbo.payment_orders;
        DELETE FROM dbo.merchants;

        IF OBJECT_ID('dbo.etl_extract_log', 'U') IS NOT NULL
            DELETE FROM dbo.etl_extract_log;

        IF COL_LENGTH('dbo.etl_watermark', 'pending_watermark_ts') IS NOT NULL
        BEGIN
            UPDATE dbo.etl_watermark
            SET last_watermark_ts     = '1900-01-01 00:00:00.000',
                last_batch_id         = 'INIT_SEED',
                rows_processed        = 0,
                pending_watermark_ts  = NULL,
                pending_batch_id      = NULL,
                pending_expected_rows = NULL,
                extract_status        = 'IDLE',
                updated_at            = SYSUTCDATETIME();
        END
        ELSE
        BEGIN
            UPDATE dbo.etl_watermark
            SET last_watermark_ts = '1900-01-01 00:00:00.000',
                last_batch_id     = 'INIT_SEED',
                rows_processed    = 0,
                updated_at        = SYSUTCDATETIME();
        END;

    COMMIT TRAN;
END;

-- ----------------------------------------------------------------------------
-- 2. Resolve batch directory paths (supports both naming conventions)
-- ----------------------------------------------------------------------------
DECLARE @dir_initial NVARCHAR(500);
DECLARE @dir_b1      NVARCHAR(500);
DECLARE @dir_b2      NVARCHAR(500);
DECLARE @exists      INT;

DECLARE @probe_init NVARCHAR(600) = @data_dir + N'\initial\merchants.csv';
EXEC master.dbo.xp_fileexist @probe_init, @exists OUTPUT;
IF @exists = 1
    SET @dir_initial = @data_dir + N'\initial';
ELSE
BEGIN
    SET @probe_init = @data_dir + N'\batch_00_initial\merchants.csv';
    EXEC master.dbo.xp_fileexist @probe_init, @exists OUTPUT;
    IF @exists = 1
        SET @dir_initial = @data_dir + N'\batch_00_initial';
    ELSE
        THROW 51002, 'Could not find initial batch folder (initial or batch_00_initial) under $(DATA_DIR).', 1;
END;

SET @dir_b1 = @data_dir + N'\incremental\batch_001';
DECLARE @probe_b1 NVARCHAR(500) = @dir_b1 + N'\payment_orders.csv';
EXEC master.dbo.xp_fileexist @probe_b1, @exists OUTPUT;
IF @exists = 0
BEGIN
    SET @dir_b1 = @data_dir + N'\batch_01_incremental';
    SET @probe_b1 = @dir_b1 + N'\payment_orders.csv';
    EXEC master.dbo.xp_fileexist @probe_b1, @exists OUTPUT;
    IF @exists = 0
        THROW 51003, 'Could not find batch_001 / batch_01_incremental under $(DATA_DIR).', 1;
END;

SET @dir_b2 = @data_dir + N'\incremental\batch_002';
DECLARE @probe_b2 NVARCHAR(500) = @dir_b2 + N'\payment_orders.csv';
EXEC master.dbo.xp_fileexist @probe_b2, @exists OUTPUT;
IF @exists = 0
BEGIN
    SET @dir_b2 = @data_dir + N'\batch_02_incremental';
    SET @probe_b2 = @dir_b2 + N'\payment_orders.csv';
    EXEC master.dbo.xp_fileexist @probe_b2, @exists OUTPUT;
    IF @exists = 0
        THROW 51004, 'Could not find batch_002 / batch_02_incremental under $(DATA_DIR).', 1;
END;

-- ----------------------------------------------------------------------------
-- 3. Create reusable staging temp tables matching exact CSV headers
-- ----------------------------------------------------------------------------
IF OBJECT_ID('tempdb..#stg_merchants') IS NOT NULL DROP TABLE #stg_merchants;
CREATE TABLE #stg_merchants (
    merchant_id            VARCHAR(32)    NOT NULL,
    merchant_name          NVARCHAR(150)  NOT NULL,
    mcc_code               VARCHAR(10)    NOT NULL,
    settlement_currency    CHAR(3)        NOT NULL,
    contracted_mdr_rate    DECIMAL(6,4)   NOT NULL,
    tax_rate_on_fee        DECIMAL(6,4)   NOT NULL,
    settlement_cycle_days  TINYINT        NOT NULL,
    status                 VARCHAR(20)    NOT NULL,
    created_at             DATETIME2(3)   NOT NULL,
    updated_at             DATETIME2(3)   NOT NULL
);

IF OBJECT_ID('tempdb..#stg_payment_orders') IS NOT NULL DROP TABLE #stg_payment_orders;
CREATE TABLE #stg_payment_orders (
    order_id         VARCHAR(40)    NOT NULL,
    merchant_id      VARCHAR(32)    NOT NULL,
    customer_id      VARCHAR(40)    NOT NULL,
    payment_method   VARCHAR(24)    NOT NULL,
    currency         CHAR(3)        NOT NULL,
    gross_amount     DECIMAL(18,2)  NOT NULL,
    order_status     VARCHAR(24)    NOT NULL,
    order_timestamp  DATETIME2(3)   NOT NULL,
    created_at       DATETIME2(3)   NOT NULL,
    updated_at       DATETIME2(3)   NOT NULL
);

IF OBJECT_ID('tempdb..#stg_gateway_captures') IS NOT NULL DROP TABLE #stg_gateway_captures;
CREATE TABLE #stg_gateway_captures (
    capture_id            VARCHAR(48)    NOT NULL,
    order_id              VARCHAR(40)    NOT NULL,
    gateway_name          VARCHAR(32)    NOT NULL,
    gateway_txn_id        VARCHAR(64)    NOT NULL,
    captured_amount       DECIMAL(18,2)  NOT NULL,
    gateway_fee_amount    DECIMAL(18,2)  NOT NULL,
    capture_status        VARCHAR(24)    NOT NULL,
    is_duplicate_callback BIT            NOT NULL,
    callback_received_at  DATETIME2(3)   NOT NULL,
    created_at            DATETIME2(3)   NOT NULL,
    updated_at            DATETIME2(3)   NOT NULL
);

IF OBJECT_ID('tempdb..#stg_bank_settlements') IS NOT NULL DROP TABLE #stg_bank_settlements;
CREATE TABLE #stg_bank_settlements (
    settlement_id       VARCHAR(48)    NOT NULL,
    order_id            VARCHAR(40)    NOT NULL,
    capture_id          VARCHAR(48)    NOT NULL,
    settlement_batch_id VARCHAR(40)    NOT NULL,
    settlement_type     VARCHAR(24)    NOT NULL,
    gross_amount        DECIMAL(18,2)  NOT NULL,
    fee_amount          DECIMAL(18,2)  NOT NULL,
    tax_amount          DECIMAL(18,2)  NOT NULL,
    net_settled         DECIMAL(18,2)  NOT NULL,
    settlement_lag_days TINYINT        NOT NULL,
    settlement_date     DATE           NOT NULL,
    settled_at          DATETIME2(3)   NOT NULL,
    created_at          DATETIME2(3)   NOT NULL,
    updated_at          DATETIME2(3)   NOT NULL
);

-- 4. Load batches (initial -> batch_001 -> batch_002) via BULK INSERT -> MERGE
-- ----------------------------------------------------------------------------
DECLARE @sql       NVARCHAR(MAX);
DECLARE @csv_path  NVARCHAR(600);

DECLARE @batches TABLE (
    seq_no     INT           NOT NULL PRIMARY KEY,
    batch_name VARCHAR(32)   NOT NULL,
    batch_dir  NVARCHAR(500) NOT NULL
);
INSERT INTO @batches (seq_no, batch_name, batch_dir)
VALUES
    (1, 'initial',   @dir_initial),
    (2, 'batch_001', @dir_b1),
    (3, 'batch_002', @dir_b2);

DECLARE @seq       INT = 1;
DECLARE @b_name    VARCHAR(32);
DECLARE @b_dir     NVARCHAR(500);

WHILE @seq <= 3
BEGIN
    SELECT @b_name = batch_name, @b_dir = batch_dir
    FROM @batches
    WHERE seq_no = @seq;

    PRINT CONCAT('Loading batch [', @b_name, '] from ', @b_dir, ' ...');

    BEGIN TRAN;

        -- 0) merchants (initial load and incremental SCD2 updates if merchants.csv exists)
        SET @csv_path = @b_dir + N'\merchants.csv';
        EXEC master.dbo.xp_fileexist @csv_path, @exists OUTPUT;
        IF @exists = 1
        BEGIN
            TRUNCATE TABLE #stg_merchants;
            SET @sql = N'BULK INSERT #stg_merchants FROM N''' + REPLACE(@csv_path, N'''', N'''''') + N''' WITH (FORMAT = ''CSV'', FIRSTROW = 2, TABLOCK);';
            EXEC sys.sp_executesql @sql;

            ;WITH dedup_merchants AS (
                SELECT *,
                       ROW_NUMBER() OVER (PARTITION BY merchant_id ORDER BY updated_at DESC) AS rn
                FROM #stg_merchants
            )
            MERGE dbo.merchants AS tgt
            USING (SELECT * FROM dedup_merchants WHERE rn = 1) AS src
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
                    tgt.updated_at            = src.updated_at
            WHEN NOT MATCHED BY TARGET THEN
                INSERT (
                    merchant_id, merchant_name, mcc_code, settlement_currency,
                    contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
                    status, created_at, updated_at
                )
                VALUES (
                    src.merchant_id, src.merchant_name, src.mcc_code, src.settlement_currency,
                    src.contracted_mdr_rate, src.tax_rate_on_fee, src.settlement_cycle_days,
                    src.status, src.created_at, src.updated_at
                );
        END;

        -- 1) payment_orders (keep latest snapshot per order_id within the CSV)
        TRUNCATE TABLE #stg_payment_orders;
        SET @csv_path = @b_dir + N'\payment_orders.csv';
        SET @sql = N'BULK INSERT #stg_payment_orders FROM N''' + REPLACE(@csv_path, N'''', N'''''') + N''' WITH (FORMAT = ''CSV'', FIRSTROW = 2, TABLOCK);';
        EXEC sys.sp_executesql @sql;

        ;WITH dedup_orders AS (
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS rn
            FROM #stg_payment_orders
        )
        MERGE dbo.payment_orders AS tgt
        USING (SELECT * FROM dedup_orders WHERE rn = 1) AS src
        ON tgt.order_id = src.order_id
        WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN
            UPDATE SET
                tgt.merchant_id     = src.merchant_id,
                tgt.customer_id     = src.customer_id,
                tgt.payment_method  = src.payment_method,
                tgt.currency        = src.currency,
                tgt.gross_amount    = src.gross_amount,
                tgt.order_status    = src.order_status,
                tgt.order_timestamp = src.order_timestamp,
                tgt.updated_at      = src.updated_at
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (
                order_id, merchant_id, customer_id, payment_method,
                currency, gross_amount, order_status, order_timestamp,
                created_at, updated_at
            )
            VALUES (
                src.order_id, src.merchant_id, src.customer_id, src.payment_method,
                src.currency, src.gross_amount, src.order_status, src.order_timestamp,
                src.created_at, src.updated_at
            );

        -- 2) gateway_captures (preserves duplicate gateway_txn_id callbacks since IX is non-unique)
        TRUNCATE TABLE #stg_gateway_captures;
        SET @csv_path = @b_dir + N'\gateway_captures.csv';
        SET @sql = N'BULK INSERT #stg_gateway_captures FROM N''' + REPLACE(@csv_path, N'''', N'''''') + N''' WITH (FORMAT = ''CSV'', FIRSTROW = 2, TABLOCK);';
        EXEC sys.sp_executesql @sql;

        ;WITH dedup_captures AS (
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY capture_id ORDER BY updated_at DESC) AS rn
            FROM #stg_gateway_captures
        )
        MERGE dbo.gateway_captures AS tgt
        USING (SELECT * FROM dedup_captures WHERE rn = 1) AS src
        ON tgt.capture_id = src.capture_id
        WHEN MATCHED AND src.updated_at >= tgt.updated_at THEN
            UPDATE SET
                tgt.order_id              = src.order_id,
                tgt.gateway_name          = src.gateway_name,
                tgt.gateway_txn_id        = src.gateway_txn_id,
                tgt.captured_amount       = src.captured_amount,
                tgt.gateway_fee_amount    = src.gateway_fee_amount,
                tgt.capture_status        = src.capture_status,
                tgt.is_duplicate_callback = src.is_duplicate_callback,
                tgt.callback_received_at  = src.callback_received_at,
                tgt.updated_at            = src.updated_at
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (
                capture_id, order_id, gateway_name, gateway_txn_id,
                captured_amount, gateway_fee_amount, capture_status,
                is_duplicate_callback, callback_received_at, created_at, updated_at
            )
            VALUES (
                src.capture_id, src.order_id, src.gateway_name, src.gateway_txn_id,
                src.captured_amount, src.gateway_fee_amount, src.capture_status,
                src.is_duplicate_callback, src.callback_received_at, src.created_at, src.updated_at
            );

        -- 3) bank_settlements
        TRUNCATE TABLE #stg_bank_settlements;
        SET @csv_path = @b_dir + N'\bank_settlements.csv';
        SET @sql = N'BULK INSERT #stg_bank_settlements FROM N''' + REPLACE(@csv_path, N'''', N'''''') + N''' WITH (FORMAT = ''CSV'', FIRSTROW = 2, TABLOCK);';
        EXEC sys.sp_executesql @sql;

        ;WITH dedup_settlements AS (
            SELECT *,
                   ROW_NUMBER() OVER (PARTITION BY settlement_id ORDER BY updated_at DESC) AS rn
            FROM #stg_bank_settlements
        )
        MERGE dbo.bank_settlements AS tgt
        USING (SELECT * FROM dedup_settlements WHERE rn = 1) AS src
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
                tgt.updated_at          = src.updated_at
        WHEN NOT MATCHED BY TARGET THEN
            INSERT (
                settlement_id, order_id, capture_id, settlement_batch_id,
                settlement_type, gross_amount, fee_amount, tax_amount,
                net_settled, settlement_lag_days, settlement_date,
                settled_at, created_at, updated_at
            )
            VALUES (
                src.settlement_id, src.order_id, src.capture_id, src.settlement_batch_id,
                src.settlement_type, src.gross_amount, src.fee_amount, src.tax_amount,
                src.net_settled, src.settlement_lag_days, src.settlement_date,
                src.settled_at, src.created_at, src.updated_at
            );

    COMMIT TRAN;

    SET @seq += 1;
END;

-- ----------------------------------------------------------------------------
-- 5. Print final row counts across all 4 business tables
-- ----------------------------------------------------------------------------
SELECT 'merchants'        AS table_name, COUNT(*) AS row_count FROM dbo.merchants
UNION ALL
SELECT 'payment_orders'   AS table_name, COUNT(*) AS row_count FROM dbo.payment_orders
UNION ALL
SELECT 'gateway_captures' AS table_name, COUNT(*) AS row_count FROM dbo.gateway_captures
UNION ALL
SELECT 'bank_settlements' AS table_name, COUNT(*) AS row_count FROM dbo.bank_settlements;
GO
