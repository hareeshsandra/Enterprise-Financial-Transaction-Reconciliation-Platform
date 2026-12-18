SELECT
    settlement_id,
    order_id,
    capture_id,
    settlement_batch_id,
    settlement_type,
    CAST(gross_amount AS DECIMAL(18,2)) AS gross_amount,
    CAST(fee_amount AS DECIMAL(18,2)) AS fee_amount,
    CAST(tax_amount AS DECIMAL(18,2)) AS tax_amount,
    CAST(net_settled AS DECIMAL(18,2)) AS net_settled,
    CAST(settlement_lag_days AS INTEGER) AS settlement_lag_days,
    CAST(settlement_date AS DATE) AS settlement_date,
    settled_at,
    created_at,
    updated_at,
    batch_id
FROM {{ source('silver', 'fct_bank_settlements') }}
