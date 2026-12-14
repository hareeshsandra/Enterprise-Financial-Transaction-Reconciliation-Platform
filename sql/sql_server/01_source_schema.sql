-- ============================================================================
-- Module 1: SQL Server OLTP Source Schema
-- Project: payment-ledger-reconciliation-platform
-- Purpose: Transactional payment ledger tables with strict DECIMAL(18,2)
--          monetary precision, foreign keys, and incremental updated_at tracking.
-- ============================================================================

-- 1. Merchants master table
CREATE TABLE dbo.merchants (
    merchant_id            VARCHAR(32)    NOT NULL,
    merchant_name          NVARCHAR(150)  NOT NULL,
    mcc_code               VARCHAR(10)    NOT NULL,
    settlement_currency    CHAR(3)        NOT NULL CONSTRAINT DF_merchants_currency DEFAULT ('USD'),
    contracted_mdr_rate    DECIMAL(6,4)   NOT NULL, -- e.g. 0.0225 = 2.25%
    tax_rate_on_fee        DECIMAL(6,4)   NOT NULL CONSTRAINT DF_merchants_tax_rate DEFAULT (0.1800),
    settlement_cycle_days  TINYINT        NOT NULL CONSTRAINT DF_merchants_cycle DEFAULT (1),
    status                 VARCHAR(20)    NOT NULL CONSTRAINT DF_merchants_status DEFAULT ('ACTIVE'),
    created_at             DATETIME2(3)   NOT NULL CONSTRAINT DF_merchants_created DEFAULT (SYSUTCDATETIME()),
    updated_at             DATETIME2(3)   NOT NULL CONSTRAINT DF_merchants_updated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT PK_merchants PRIMARY KEY CLUSTERED (merchant_id),
    CONSTRAINT CK_merchants_mdr_rate CHECK (contracted_mdr_rate >= 0 AND contracted_mdr_rate < 1)
);
GO

-- 2. Customer payment orders (Order Management / Checkout Service)
CREATE TABLE dbo.payment_orders (
    order_id         VARCHAR(40)    NOT NULL,
    merchant_id      VARCHAR(32)    NOT NULL,
    customer_id      VARCHAR(40)    NOT NULL,
    payment_method   VARCHAR(24)    NOT NULL, -- CARD, UPI, NETBANKING, WALLET
    currency         CHAR(3)        NOT NULL CONSTRAINT DF_payment_orders_currency DEFAULT ('USD'),
    gross_amount     DECIMAL(18,2)  NOT NULL,
    order_status     VARCHAR(24)    NOT NULL, -- CREATED, AUTHORIZED, CAPTURED, SETTLED, REFUNDED, CHARGEBACK, FAILED
    order_timestamp  DATETIME2(3)   NOT NULL,
    created_at       DATETIME2(3)   NOT NULL CONSTRAINT DF_payment_orders_created DEFAULT (SYSUTCDATETIME()),
    updated_at       DATETIME2(3)   NOT NULL CONSTRAINT DF_payment_orders_updated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT PK_payment_orders PRIMARY KEY CLUSTERED (order_id),
    CONSTRAINT FK_payment_orders_merchant FOREIGN KEY (merchant_id)
        REFERENCES dbo.merchants (merchant_id),
    CONSTRAINT CK_payment_orders_gross_amount CHECK (gross_amount > 0)
);
GO

-- 3. Payment gateway capture callbacks (allows duplicate gateway_txn_id webhook retries)
CREATE TABLE dbo.gateway_captures (
    capture_id            VARCHAR(48)    NOT NULL,
    order_id              VARCHAR(40)    NOT NULL,
    gateway_name          VARCHAR(32)    NOT NULL, -- STRIPE, ADYEN, RAZORPAY, CHECKOUT
    gateway_txn_id        VARCHAR(64)    NOT NULL, -- Non-unique to capture duplicate webhook callbacks
    captured_amount       DECIMAL(18,2)  NOT NULL,
    gateway_fee_amount    DECIMAL(18,2)  NOT NULL,
    capture_status        VARCHAR(24)    NOT NULL, -- SUCCESS, FAILED, REVERSED
    is_duplicate_callback BIT            NOT NULL CONSTRAINT DF_gateway_captures_dup DEFAULT (0),
    callback_received_at  DATETIME2(3)   NOT NULL,
    created_at            DATETIME2(3)   NOT NULL CONSTRAINT DF_gateway_captures_created DEFAULT (SYSUTCDATETIME()),
    updated_at            DATETIME2(3)   NOT NULL CONSTRAINT DF_gateway_captures_updated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT PK_gateway_captures PRIMARY KEY CLUSTERED (capture_id),
    CONSTRAINT FK_gateway_captures_order FOREIGN KEY (order_id)
        REFERENCES dbo.payment_orders (order_id),
    CONSTRAINT CK_gateway_captures_amounts CHECK (captured_amount >= 0 AND gateway_fee_amount >= 0)
);
GO

-- 4. Acquiring bank settlement & reversal ledger
CREATE TABLE dbo.bank_settlements (
    settlement_id       VARCHAR(48)    NOT NULL,
    order_id            VARCHAR(40)    NOT NULL,
    capture_id          VARCHAR(48)    NOT NULL,
    settlement_batch_id VARCHAR(40)    NOT NULL,
    settlement_type     VARCHAR(24)    NOT NULL, -- SETTLEMENT, REFUND_REVERSAL, CHARGEBACK_REVERSAL
    gross_amount        DECIMAL(18,2)  NOT NULL, -- Positive for settlements, negative for reversals
    fee_amount          DECIMAL(18,2)  NOT NULL,
    tax_amount          DECIMAL(18,2)  NOT NULL,
    net_settled         DECIMAL(18,2)  NOT NULL,
    settlement_lag_days TINYINT        NOT NULL, -- 0 = T+0, 1 = T+1, 2 = T+2
    settlement_date     DATE           NOT NULL,
    settled_at          DATETIME2(3)   NOT NULL,
    created_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_bank_settlements_created DEFAULT (SYSUTCDATETIME()),
    updated_at          DATETIME2(3)   NOT NULL CONSTRAINT DF_bank_settlements_updated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT PK_bank_settlements PRIMARY KEY CLUSTERED (settlement_id),
    CONSTRAINT FK_bank_settlements_order FOREIGN KEY (order_id)
        REFERENCES dbo.payment_orders (order_id),
    CONSTRAINT FK_bank_settlements_capture FOREIGN KEY (capture_id)
        REFERENCES dbo.gateway_captures (capture_id)
);
GO

-- 5. Incremental CDC / watermark tracking table for ETL extraction
CREATE TABLE dbo.etl_watermark (
    table_name         VARCHAR(64)   NOT NULL,
    last_watermark_ts  DATETIME2(3)  NOT NULL,
    last_batch_id      VARCHAR(40)   NOT NULL,
    rows_processed     BIGINT        NOT NULL CONSTRAINT DF_etl_watermark_rows DEFAULT (0),
    updated_at         DATETIME2(3)  NOT NULL CONSTRAINT DF_etl_watermark_updated DEFAULT (SYSUTCDATETIME()),
    CONSTRAINT PK_etl_watermark PRIMARY KEY CLUSTERED (table_name)
);
GO

-- Supporting indexes for incremental pulls and reconciliation joins
CREATE NONCLUSTERED INDEX IX_payment_orders_updated_at
    ON dbo.payment_orders (updated_at) INCLUDE (merchant_id, order_status, gross_amount);

CREATE NONCLUSTERED INDEX IX_gateway_captures_txn_id
    ON dbo.gateway_captures (gateway_txn_id, order_id);

CREATE NONCLUSTERED INDEX IX_gateway_captures_updated_at
    ON dbo.gateway_captures (updated_at) INCLUDE (order_id, capture_status, captured_amount);

CREATE NONCLUSTERED INDEX IX_bank_settlements_updated_at
    ON dbo.bank_settlements (updated_at) INCLUDE (order_id, settlement_type, net_settled, settlement_date);
GO
