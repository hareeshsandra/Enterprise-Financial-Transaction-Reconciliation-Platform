-- Singular test: verifies zero duplicate (order_id, capture_id, settlement_id) grain rows.

SELECT
    order_id,
    capture_id,
    settlement_id,
    COUNT(*) AS row_count
FROM {{ ref('fct_payment_settlements') }}
GROUP BY
    order_id,
    capture_id,
    settlement_id
HAVING COUNT(*) > 1
