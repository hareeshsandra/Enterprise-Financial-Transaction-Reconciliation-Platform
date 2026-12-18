SELECT
    order_id,
    merchant_id,
    customer_id,
    payment_method,
    currency,
    CAST(gross_amount AS DECIMAL(18,2)) AS gross_amount,
    order_status,
    order_timestamp,
    CAST(order_timestamp AS DATE) AS order_date,
    created_at,
    updated_at,
    batch_id
FROM {{ source('silver', 'fct_orders') }}
