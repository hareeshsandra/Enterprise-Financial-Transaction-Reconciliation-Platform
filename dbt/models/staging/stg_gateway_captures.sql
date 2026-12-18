SELECT
    capture_id,
    order_id,
    gateway_name,
    gateway_txn_id,
    CAST(captured_amount AS DECIMAL(18,2)) AS captured_amount,
    CAST(gateway_fee_amount AS DECIMAL(18,2)) AS gateway_fee_amount,
    capture_status,
    callback_received_at,
    created_at,
    updated_at,
    batch_id
FROM {{ source('silver', 'fct_gateway_captures') }}
