WITH quarantine_merchants AS (
    SELECT
        CAST('QUARANTINE' AS VARCHAR) AS exception_source,
        CAST('q_merchants' AS VARCHAR) AS source_table,
        CAST(COALESCE(merchant_id, 'UNKNOWN_MERCHANT') AS VARCHAR) AS record_key,
        CAST(NULL AS VARCHAR) AS order_id,
        CAST(merchant_id AS VARCHAR) AS merchant_id,
        CAST(rejection_reason AS VARCHAR) AS exception_category,
        CAST(0.00 AS DECIMAL(18,2)) AS expected_amount,
        CAST(0.00 AS DECIMAL(18,2)) AS actual_amount,
        CAST(0.00 AS DECIMAL(18,2)) AS variance_amount,
        CAST(batch_id AS VARCHAR) AS batch_id,
        CAST(COALESCE(updated_at, quarantined_at) AS DATE) AS event_date
    FROM {{ source('quarantine', 'q_merchants') }}
),

quarantine_orders AS (
    SELECT
        CAST('QUARANTINE' AS VARCHAR) AS exception_source,
        CAST('q_payment_orders' AS VARCHAR) AS source_table,
        CAST(COALESCE(order_id, 'UNKNOWN_ORDER') AS VARCHAR) AS record_key,
        CAST(order_id AS VARCHAR) AS order_id,
        CAST(merchant_id AS VARCHAR) AS merchant_id,
        CAST(rejection_reason AS VARCHAR) AS exception_category,
        CAST(COALESCE(gross_amount, 0.00) AS DECIMAL(18,2)) AS expected_amount,
        CAST(0.00 AS DECIMAL(18,2)) AS actual_amount,
        CAST(COALESCE(gross_amount, 0.00) AS DECIMAL(18,2)) AS variance_amount,
        CAST(batch_id AS VARCHAR) AS batch_id,
        CAST(COALESCE(order_timestamp, quarantined_at) AS DATE) AS event_date
    FROM {{ source('quarantine', 'q_payment_orders') }}
),

quarantine_captures AS (
    SELECT
        CAST('QUARANTINE' AS VARCHAR) AS exception_source,
        CAST('q_gateway_captures' AS VARCHAR) AS source_table,
        CAST(COALESCE(capture_id, 'UNKNOWN_CAPTURE') AS VARCHAR) AS record_key,
        CAST(order_id AS VARCHAR) AS order_id,
        CAST(NULL AS VARCHAR) AS merchant_id,
        CAST(rejection_reason AS VARCHAR) AS exception_category,
        CAST(COALESCE(captured_amount, 0.00) AS DECIMAL(18,2)) AS expected_amount,
        CAST(0.00 AS DECIMAL(18,2)) AS actual_amount,
        CAST(COALESCE(captured_amount, 0.00) AS DECIMAL(18,2)) AS variance_amount,
        CAST(batch_id AS VARCHAR) AS batch_id,
        CAST(COALESCE(callback_received_at, quarantined_at) AS DATE) AS event_date
    FROM {{ source('quarantine', 'q_gateway_captures') }}
),

quarantine_settlements AS (
    SELECT
        CAST('QUARANTINE' AS VARCHAR) AS exception_source,
        CAST('q_bank_settlements' AS VARCHAR) AS source_table,
        CAST(COALESCE(settlement_id, 'UNKNOWN_SETTLEMENT') AS VARCHAR) AS record_key,
        CAST(order_id AS VARCHAR) AS order_id,
        CAST(NULL AS VARCHAR) AS merchant_id,
        CAST(rejection_reason AS VARCHAR) AS exception_category,
        CAST(COALESCE(expected_net, 0.00) AS DECIMAL(18,2)) AS expected_amount,
        CAST(COALESCE(net_settled, 0.00) AS DECIMAL(18,2)) AS actual_amount,
        CAST(COALESCE(variance_amount, 0.00) AS DECIMAL(18,2)) AS variance_amount,
        CAST(batch_id AS VARCHAR) AS batch_id,
        CAST(COALESCE(settlement_date, CAST(quarantined_at AS DATE)) AS DATE) AS event_date
    FROM {{ source('quarantine', 'q_bank_settlements') }}
),

silver_exceptions AS (
    SELECT
        CAST('SILVER_MART' AS VARCHAR) AS exception_source,
        CAST('fct_payment_settlements' AS VARCHAR) AS source_table,
        CAST(settlement_line_key AS VARCHAR) AS record_key,
        CAST(order_id AS VARCHAR) AS order_id,
        CAST(merchant_id AS VARCHAR) AS merchant_id,
        CAST(recon_status AS VARCHAR) AS exception_category,
        CAST(gross_amount - expected_fee - tax_amount AS DECIMAL(18,2)) AS expected_amount,
        CAST(net_settled AS DECIMAL(18,2)) AS actual_amount,
        CAST(fee_variance AS DECIMAL(18,2)) AS variance_amount,
        CAST(NULL AS VARCHAR) AS batch_id,
        CAST(COALESCE(settlement_date, order_date) AS DATE) AS event_date
    FROM {{ ref('fct_payment_settlements') }}
    WHERE recon_status <> 'MATCHED'
),

combined AS (
    SELECT * FROM quarantine_merchants
    UNION ALL
    SELECT * FROM quarantine_orders
    UNION ALL
    SELECT * FROM quarantine_captures
    UNION ALL
    SELECT * FROM quarantine_settlements
    UNION ALL
    SELECT * FROM silver_exceptions
)

SELECT
    exception_source,
    source_table,
    record_key,
    order_id,
    merchant_id,
    exception_category,
    expected_amount,
    actual_amount,
    variance_amount,
    batch_id,
    event_date,
    CAST({{ dbt.datediff("event_date", "CURRENT_DATE", "day") }} AS INTEGER) AS days_open
FROM combined
