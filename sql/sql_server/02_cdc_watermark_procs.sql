-- ============================================================================
-- Module 2: Watermark-Based Incremental Extraction Procedures
-- Target Database: PaymentLedgerSource (SQL Server)
-- Purpose:
--   Provides crash-safe, two-phase watermark-based incremental extraction
--   (application-level updated_at watermarks, not native SQL Server CDC):
--     1. dbo.usp_BeginExtract  : Freezes upper timestamp bound without advancing
--                                the committed watermark.
--     2. dbo.usp_GetDelta      : Extracts rows in (last_watermark_ts, pending_watermark_ts].
--     3. dbo.usp_CommitExtract : Verifies all expected tables extracted and
--                                validates exported row count before advancing
--                                last_watermark_ts; rolls back cleanly on mismatch.
--     4. dbo.usp_AbortExtract  : Discards pending extraction window without
--                                modifying committed watermarks.
-- ============================================================================

USE PaymentLedgerSource;
GO

-- 1. Extend dbo.etl_watermark idempotently to hold frozen extraction bounds
IF COL_LENGTH('dbo.etl_watermark', 'pending_watermark_ts') IS NULL
BEGIN
    ALTER TABLE dbo.etl_watermark ADD
        pending_watermark_ts  DATETIME2(3) NULL,
        pending_batch_id      VARCHAR(40)  NULL,
        pending_expected_rows BIGINT       NULL,
        extract_status        VARCHAR(20)  NOT NULL
            CONSTRAINT DF_etl_watermark_extract_status DEFAULT ('IDLE');
END;
GO

-- 2. Audit log for every watermark extract batch and table window
IF OBJECT_ID('dbo.etl_extract_log', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.etl_extract_log (
        log_id          BIGINT        IDENTITY(1,1) NOT NULL,
        batch_id        VARCHAR(40)   NOT NULL,
        table_name      VARCHAR(64)   NOT NULL,
        window_start_ts DATETIME2(3)  NOT NULL,
        window_end_ts   DATETIME2(3)  NOT NULL,
        extracted_rows  BIGINT        NULL,
        expected_rows   BIGINT        NULL,
        status          VARCHAR(24)   NOT NULL, -- STARTED, EXTRACTED, COMMITTED, ABORTED
        started_at      DATETIME2(3)  NOT NULL CONSTRAINT DF_etl_extract_log_started DEFAULT (SYSUTCDATETIME()),
        completed_at    DATETIME2(3)  NULL,
        error_message   NVARCHAR(400) NULL,
        CONSTRAINT PK_etl_extract_log PRIMARY KEY CLUSTERED (log_id),
        CONSTRAINT UQ_etl_extract_log_batch_table UNIQUE (batch_id, table_name)
    );
END;
GO

-- 3. Seed baseline watermarks for all 4 source tables if missing
MERGE dbo.etl_watermark AS tgt
USING (
    VALUES
        ('merchants'),
        ('payment_orders'),
        ('gateway_captures'),
        ('bank_settlements')
) AS src (table_name)
ON tgt.table_name = src.table_name
WHEN NOT MATCHED BY TARGET THEN
    INSERT (table_name, last_watermark_ts, last_batch_id, rows_processed, updated_at, extract_status)
    VALUES (src.table_name, '1900-01-01 00:00:00.000', 'INIT_SEED', 0, SYSUTCDATETIME(), 'IDLE');
GO

-- 4. Begin Extract: freeze upper bound without advancing last_watermark_ts
CREATE OR ALTER PROCEDURE dbo.usp_BeginExtract
    @batch_id       VARCHAR(40),
    @upper_bound_ts DATETIME2(3) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @batch_id IS NULL OR LTRIM(RTRIM(@batch_id)) = ''
        THROW 50001, '@batch_id must be a non-empty string.', 1;

    DECLARE @frozen_ts DATETIME2(3) = COALESCE(@upper_bound_ts, SYSUTCDATETIME());

    BEGIN TRY
        BEGIN TRAN;

        -- Prevent overlapping extraction runs for a different batch
        IF EXISTS (
            SELECT 1
            FROM dbo.etl_watermark WITH (UPDLOCK, HOLDLOCK)
            WHERE extract_status = 'IN_PROGRESS'
              AND ISNULL(pending_batch_id, '') <> @batch_id
        )
        BEGIN
            THROW 50002, 'Another incremental extract batch is already IN_PROGRESS. Commit or abort it first.', 1;
        END;

        -- Prevent re-using an already committed batch_id
        IF EXISTS (
            SELECT 1
            FROM dbo.etl_extract_log
            WHERE batch_id = @batch_id
              AND status = 'COMMITTED'
        )
        BEGIN
            THROW 50003, 'Batch ID has already been committed. Use a new @batch_id.', 1;
        END;

        -- Guard against upper bound earlier than any committed watermark
        IF EXISTS (
            SELECT 1
            FROM dbo.etl_watermark
            WHERE @frozen_ts < last_watermark_ts
        )
        BEGIN
            THROW 50004, 'Frozen @upper_bound_ts cannot precede committed last_watermark_ts.', 1;
        END;

        -- Freeze pending upper bound ONLY; committed last_watermark_ts remains untouched
        UPDATE dbo.etl_watermark
        SET pending_watermark_ts  = @frozen_ts,
            pending_batch_id      = @batch_id,
            pending_expected_rows = 0,
            extract_status        = 'IN_PROGRESS',
            updated_at            = SYSUTCDATETIME();

        MERGE dbo.etl_extract_log AS tgt
        USING (
            SELECT
                @batch_id AS batch_id,
                table_name,
                last_watermark_ts AS window_start_ts,
                @frozen_ts AS window_end_ts
            FROM dbo.etl_watermark
        ) AS src
        ON tgt.batch_id = src.batch_id AND tgt.table_name = src.table_name
        WHEN MATCHED THEN
            UPDATE SET
                window_start_ts = src.window_start_ts,
                window_end_ts   = src.window_end_ts,
                extracted_rows  = NULL,
                expected_rows   = NULL,
                status          = 'STARTED',
                completed_at    = NULL,
                error_message   = NULL
        WHEN NOT MATCHED THEN
            INSERT (batch_id, table_name, window_start_ts, window_end_ts, status)
            VALUES (src.batch_id, src.table_name, src.window_start_ts, src.window_end_ts, 'STARTED');

        COMMIT TRAN;

        SELECT
            table_name,
            last_watermark_ts    AS window_start_ts,
            pending_watermark_ts AS window_end_ts,
            pending_batch_id     AS batch_id,
            extract_status
        FROM dbo.etl_watermark
        ORDER BY table_name;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
            ROLLBACK TRAN;
        THROW;
    END CATCH;
END;
GO

-- 5. Get Delta: select rows in (last_watermark_ts, pending_watermark_ts]
CREATE OR ALTER PROCEDURE dbo.usp_GetDelta
    @table_name VARCHAR(64),
    @batch_id   VARCHAR(40)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @table_name NOT IN ('merchants', 'payment_orders', 'gateway_captures', 'bank_settlements')
        THROW 50005, 'Unsupported @table_name for watermark-based incremental extraction.', 1;

    DECLARE @window_start DATETIME2(3);
    DECLARE @window_end   DATETIME2(3);
    DECLARE @row_count    BIGINT = 0;

    SELECT
        @window_start = last_watermark_ts,
        @window_end   = pending_watermark_ts
    FROM dbo.etl_watermark
    WHERE table_name       = @table_name
      AND pending_batch_id = @batch_id
      AND extract_status   = 'IN_PROGRESS';

    IF @window_end IS NULL
        THROW 50006, 'No IN_PROGRESS extract window found for the specified @table_name and @batch_id.', 1;

    IF @table_name = 'merchants'
    BEGIN
        SELECT
            merchant_id, merchant_name, mcc_code, settlement_currency,
            contracted_mdr_rate, tax_rate_on_fee, settlement_cycle_days,
            status, created_at, updated_at
        FROM dbo.merchants
        WHERE updated_at > @window_start
          AND updated_at <= @window_end
        ORDER BY updated_at ASC, merchant_id ASC;

        SET @row_count = @@ROWCOUNT;
    END
    ELSE IF @table_name = 'payment_orders'
    BEGIN
        SELECT
            order_id, merchant_id, customer_id, payment_method,
            currency, gross_amount, order_status, order_timestamp,
            created_at, updated_at
        FROM dbo.payment_orders
        WHERE updated_at > @window_start
          AND updated_at <= @window_end
        ORDER BY updated_at ASC, order_id ASC;

        SET @row_count = @@ROWCOUNT;
    END
    ELSE IF @table_name = 'gateway_captures'
    BEGIN
        SELECT
            capture_id, order_id, gateway_name, gateway_txn_id,
            captured_amount, gateway_fee_amount, capture_status,
            is_duplicate_callback, callback_received_at, created_at, updated_at
        FROM dbo.gateway_captures
        WHERE updated_at > @window_start
          AND updated_at <= @window_end
        ORDER BY updated_at ASC, capture_id ASC;

        SET @row_count = @@ROWCOUNT;
    END
    ELSE IF @table_name = 'bank_settlements'
    BEGIN
        SELECT
            settlement_id, order_id, capture_id, settlement_batch_id,
            settlement_type, gross_amount, fee_amount, tax_amount,
            net_settled, settlement_lag_days, settlement_date,
            settled_at, created_at, updated_at
        FROM dbo.bank_settlements
        WHERE updated_at > @window_start
          AND updated_at <= @window_end
        ORDER BY updated_at ASC, settlement_id ASC;

        SET @row_count = @@ROWCOUNT;
    END;

    -- Record extracted row count for commit-time validation
    UPDATE dbo.etl_watermark
    SET pending_expected_rows = @row_count,
        updated_at            = SYSUTCDATETIME()
    WHERE table_name       = @table_name
      AND pending_batch_id = @batch_id
      AND extract_status   = 'IN_PROGRESS';

    UPDATE dbo.etl_extract_log
    SET extracted_rows = @row_count,
        status         = 'EXTRACTED'
    WHERE batch_id   = @batch_id
      AND table_name = @table_name;
END;
GO

-- 6. Abort Extract: roll back pending window without advancing committed watermark
CREATE OR ALTER PROCEDURE dbo.usp_AbortExtract
    @batch_id VARCHAR(40),
    @reason   NVARCHAR(400) = N'Aborted by caller'
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @batch_id IS NULL OR LTRIM(RTRIM(@batch_id)) = ''
        THROW 50007, '@batch_id must be provided to abort an extract.', 1;

    BEGIN TRY
        BEGIN TRAN;

        UPDATE dbo.etl_watermark
        SET pending_watermark_ts  = NULL,
            pending_batch_id      = NULL,
            pending_expected_rows = NULL,
            extract_status        = 'IDLE',
            updated_at            = SYSUTCDATETIME()
        WHERE pending_batch_id = @batch_id
          AND extract_status   = 'IN_PROGRESS';

        UPDATE dbo.etl_extract_log
        SET status        = 'ABORTED',
            completed_at  = SYSUTCDATETIME(),
            error_message = @reason
        WHERE batch_id = @batch_id
          AND status IN ('STARTED', 'EXTRACTED');

        COMMIT TRAN;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
            ROLLBACK TRAN;
        THROW;
    END CATCH;
END;
GO

-- 7. Commit Extract: verify exported row count before advancing last_watermark_ts
CREATE OR ALTER PROCEDURE dbo.usp_CommitExtract
    @batch_id      VARCHAR(40),
    @expected_rows BIGINT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    IF @batch_id IS NULL OR LTRIM(RTRIM(@batch_id)) = ''
        THROW 50008, '@batch_id must be provided to commit an extract.', 1;

    IF @expected_rows IS NULL OR @expected_rows < 0
        THROW 50009, '@expected_rows must be a non-negative integer.', 1;

    DECLARE @actual_rows           BIGINT = 0;
    DECLARE @expected_table_count  INT = 0;
    DECLARE @extracted_table_count INT = 0;
    DECLARE @err_msg               NVARCHAR(400);

    BEGIN TRY
        BEGIN TRAN;

        IF NOT EXISTS (
            SELECT 1
            FROM dbo.etl_watermark WITH (UPDLOCK, HOLDLOCK)
            WHERE pending_batch_id = @batch_id
              AND extract_status   = 'IN_PROGRESS'
        )
        BEGIN
            THROW 50010, 'No IN_PROGRESS extract found for @batch_id.', 1;
        END;

        SELECT @expected_table_count = COUNT(*)
        FROM dbo.etl_watermark;

        SELECT @extracted_table_count = COUNT(DISTINCT l.table_name)
        FROM dbo.etl_extract_log AS l
        INNER JOIN dbo.etl_watermark AS w
            ON w.table_name = l.table_name
        WHERE l.batch_id         = @batch_id
          AND l.status           = 'EXTRACTED'
          AND w.pending_batch_id = @batch_id
          AND w.extract_status   = 'IN_PROGRESS';

        IF @extracted_table_count <> @expected_table_count
        BEGIN
            SET @err_msg = CONCAT(
                N'Incomplete extraction for batch ', @batch_id,
                N': only ', @extracted_table_count,
                N' of ', @expected_table_count,
                N' expected tables completed usp_GetDelta. Rolling back watermark advancement.'
            );

            ROLLBACK TRAN;
            EXEC dbo.usp_AbortExtract @batch_id = @batch_id, @reason = @err_msg;
            THROW 50012, @err_msg, 1;
        END;

        SELECT @actual_rows = SUM(ISNULL(pending_expected_rows, 0))
        FROM dbo.etl_watermark
        WHERE pending_batch_id = @batch_id
          AND extract_status   = 'IN_PROGRESS';

        IF @actual_rows <> @expected_rows
        BEGIN
            SET @err_msg = CONCAT(
                N'Row count mismatch for batch ', @batch_id,
                N': expected ', @expected_rows,
                N', extracted ', @actual_rows,
                N'. Rolling back watermark advancement.'
            );

            -- Roll back current transaction, then cleanly abort pending extract state
            ROLLBACK TRAN;
            EXEC dbo.usp_AbortExtract @batch_id = @batch_id, @reason = @err_msg;
            THROW 50011, @err_msg, 1;
        END;

        UPDATE dbo.etl_watermark
        SET last_watermark_ts     = pending_watermark_ts,
            last_batch_id         = @batch_id,
            rows_processed        = ISNULL(pending_expected_rows, 0),
            pending_watermark_ts  = NULL,
            pending_batch_id      = NULL,
            pending_expected_rows = NULL,
            extract_status        = 'IDLE',
            updated_at            = SYSUTCDATETIME()
        WHERE pending_batch_id = @batch_id
          AND extract_status   = 'IN_PROGRESS';

        UPDATE dbo.etl_extract_log
        SET expected_rows = @expected_rows,
            status        = 'COMMITTED',
            completed_at  = SYSUTCDATETIME()
        WHERE batch_id = @batch_id
          AND status IN ('STARTED', 'EXTRACTED');

        COMMIT TRAN;

        SELECT
            table_name,
            last_watermark_ts,
            last_batch_id,
            rows_processed,
            extract_status
        FROM dbo.etl_watermark
        ORDER BY table_name;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0
            ROLLBACK TRAN;
        THROW;
    END CATCH;
END;
GO
