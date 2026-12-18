SELECT
    merchant_id,
    merchant_name,
    mcc_code,
    settlement_currency,
    CAST(contracted_mdr_rate AS DECIMAL(6,4)) AS contracted_mdr_rate,
    CAST(tax_rate_on_fee AS DECIMAL(6,4)) AS tax_rate_on_fee,
    CAST(settlement_cycle_days AS INTEGER) AS settlement_cycle_days,
    status,
    created_at,
    updated_at,
    batch_id
FROM {{ source('silver', 'dim_merchants_base') }}
