SELECT
    merchant_id,
    merchant_name,
    mcc_code,
    settlement_currency,
    CAST(mdr_pct AS DECIMAL(6,4)) AS mdr_pct,
    CAST(tax_rate_on_fee AS DECIMAL(6,4)) AS tax_rate_on_fee,
    CAST(settlement_cycle_days AS INTEGER) AS settlement_cycle_days,
    settlement_tier,
    status,
    valid_from,
    valid_to,
    CAST(is_current AS BOOLEAN) AS is_current
FROM {{ source('silver', 'merchant_fee_history') }}
