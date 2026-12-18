-- Singular test: verifies accounting balance across every settled row.
-- Must return 0 rows: gross_amount - expected_fee - tax_amount - net_settled - fee_variance = 0.00

SELECT
    settlement_line_key,
    order_id,
    settlement_id,
    gross_amount,
    expected_fee,
    tax_amount,
    net_settled,
    fee_variance,
    (gross_amount - expected_fee - tax_amount - net_settled - fee_variance) AS unexplained_variance
FROM {{ ref('fct_payment_settlements') }}
WHERE settlement_id IS NOT NULL
  AND (gross_amount - expected_fee - tax_amount - net_settled - fee_variance) <> 0.00
