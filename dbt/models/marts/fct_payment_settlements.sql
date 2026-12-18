WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

captures AS (
    SELECT * FROM {{ ref('stg_gateway_captures') }}
),

settlements AS (
    SELECT * FROM {{ ref('stg_bank_settlements') }}
),

merchants AS (
    SELECT * FROM {{ ref('stg_merchants') }}
),

merchant_fee_history AS (
    SELECT * FROM {{ ref('stg_merchant_fee_history') }}
),

joined AS (
    SELECT
        CAST(
            o.order_id || '|' || COALESCE(c.capture_id, 'UNCAPTURED') || '|' || COALESCE(s.settlement_id, 'UNSETTLED')
            AS VARCHAR
        ) AS settlement_line_key,
        CAST(o.order_id AS VARCHAR) AS order_id,
        CAST(c.capture_id AS VARCHAR) AS capture_id,
        CAST(s.settlement_id AS VARCHAR) AS settlement_id,
        CAST(o.merchant_id AS VARCHAR) AS merchant_id,
        CAST(m.merchant_name AS VARCHAR) AS merchant_name,
        CAST(m.mcc_code AS VARCHAR) AS mcc_code,
        CAST(
            COALESCE(
                mfh.settlement_tier,
                CASE WHEN m.settlement_cycle_days <= 1 THEN 'T+1_STANDARD' ELSE 'T+2_EXTENDED' END
            ) AS VARCHAR
        ) AS settlement_tier,
        CAST(o.payment_method AS VARCHAR) AS payment_method,
        CAST(c.gateway_name AS VARCHAR) AS gateway_name,
        CAST(c.gateway_txn_id AS VARCHAR) AS gateway_txn_id,
        CAST(o.currency AS VARCHAR) AS currency,
        CAST(o.order_status AS VARCHAR) AS order_status,
        CAST(c.capture_status AS VARCHAR) AS capture_status,
        CAST(s.settlement_type AS VARCHAR) AS settlement_type,
        CAST(o.order_date AS DATE) AS order_date,
        CAST(o.order_timestamp AS TIMESTAMP) AS order_timestamp,
        CAST(c.callback_received_at AS TIMESTAMP) AS callback_received_at,
        CAST(s.settlement_date AS DATE) AS settlement_date,
        CAST(s.settled_at AS TIMESTAMP) AS settled_at,
        CAST(COALESCE(mfh.mdr_pct, m.contracted_mdr_rate) AS DECIMAL(6,4)) AS mdr_pct,
        CAST(o.gross_amount AS DECIMAL(18,2)) AS order_gross_amount,
        CAST(COALESCE(c.captured_amount, 0.00) AS DECIMAL(18,2)) AS captured_amount,
        CAST(COALESCE(c.gateway_fee_amount, 0.00) AS DECIMAL(18,2)) AS gateway_fee_amount,
        CAST(COALESCE(s.gross_amount, o.gross_amount) AS DECIMAL(18,2)) AS gross_amount,
        CAST(
            CASE
                WHEN s.settlement_id IS NULL THEN 0.00
                WHEN s.settlement_type = 'SETTLEMENT'
                    THEN ROUND(s.gross_amount * COALESCE(mfh.mdr_pct, m.contracted_mdr_rate), 2)
                ELSE 0.00
            END AS DECIMAL(18,2)
        ) AS expected_fee,
        CAST(COALESCE(s.fee_amount, 0.00) AS DECIMAL(18,2)) AS actual_fee_amount,
        CAST(COALESCE(s.tax_amount, 0.00) AS DECIMAL(18,2)) AS tax_amount,
        CAST(COALESCE(s.net_settled, 0.00) AS DECIMAL(18,2)) AS net_settled,
        CAST(s.settlement_lag_days AS INTEGER) AS settlement_lag_days
    FROM orders AS o
    LEFT JOIN merchants AS m
        ON o.merchant_id = m.merchant_id
    LEFT JOIN merchant_fee_history AS mfh
        ON o.merchant_id = mfh.merchant_id
       AND o.order_timestamp >= mfh.valid_from
       AND (mfh.valid_to IS NULL OR o.order_timestamp < mfh.valid_to)
    LEFT JOIN captures AS c
        ON o.order_id = c.order_id
    LEFT JOIN settlements AS s
        ON o.order_id = s.order_id
       AND c.capture_id = s.capture_id
)

SELECT
    settlement_line_key,
    order_id,
    capture_id,
    settlement_id,
    merchant_id,
    merchant_name,
    mcc_code,
    settlement_tier,
    payment_method,
    gateway_name,
    gateway_txn_id,
    currency,
    order_status,
    capture_status,
    settlement_type,
    order_date,
    order_timestamp,
    callback_received_at,
    settlement_date,
    settled_at,
    mdr_pct,
    order_gross_amount,
    captured_amount,
    gateway_fee_amount,
    gross_amount,
    expected_fee,
    actual_fee_amount,
    tax_amount,
    net_settled,
    CAST(
        CASE
            WHEN settlement_id IS NULL THEN 0.00
            ELSE gross_amount - expected_fee - tax_amount - net_settled
        END AS DECIMAL(18,2)
    ) AS fee_variance,
    settlement_lag_days,
    CAST(
        CASE
            WHEN settlement_type IN ('REFUND_REVERSAL', 'CHARGEBACK_REVERSAL') THEN 'REVERSED'
            WHEN settlement_id IS NULL AND order_status IN ('REFUNDED', 'CHARGEBACK') THEN 'REVERSED'
            WHEN settlement_id IS NULL THEN 'UNSETTLED'
            WHEN (gross_amount - expected_fee - tax_amount - net_settled) <> 0.00 THEN 'FEE_VARIANCE'
            WHEN settlement_lag_days > 0 THEN 'LATE_SETTLEMENT'
            ELSE 'MATCHED'
        END AS VARCHAR
    ) AS recon_status
FROM joined
