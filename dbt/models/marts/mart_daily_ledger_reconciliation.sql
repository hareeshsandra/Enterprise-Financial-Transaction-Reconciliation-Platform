WITH base AS (
    SELECT
        *,
        CAST(COALESCE(settlement_date, order_date) AS DATE) AS recon_date,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY settled_at ASC NULLS LAST, settlement_id ASC NULLS LAST
        ) AS order_line_seq
    FROM {{ ref('fct_payment_settlements') }}
)

SELECT
    CAST(CAST(recon_date AS VARCHAR) || '|' || merchant_id AS VARCHAR) AS daily_merchant_key,
    CAST(recon_date AS DATE) AS recon_date,
    CAST(merchant_id AS VARCHAR) AS merchant_id,
    CAST(MAX(merchant_name) AS VARCHAR) AS merchant_name,
    CAST(MAX(mcc_code) AS VARCHAR) AS mcc_code,
    CAST(MAX(currency) AS VARCHAR) AS settlement_currency,
    CAST(COUNT(DISTINCT order_id) AS BIGINT) AS total_orders_count,
    CAST(COUNT(DISTINCT CASE WHEN settlement_type = 'SETTLEMENT' THEN order_id END) AS BIGINT) AS settled_orders_count,
    CAST(SUM(CASE WHEN order_line_seq = 1 THEN order_gross_amount ELSE 0.00 END) AS DECIMAL(18,2)) AS gross_order_volume,
    CAST(SUM(CASE WHEN order_line_seq = 1 THEN captured_amount ELSE 0.00 END) AS DECIMAL(18,2)) AS captured_volume,
    CAST(SUM(CASE WHEN settlement_id IS NOT NULL THEN net_settled ELSE 0.00 END) AS DECIMAL(18,2)) AS settled_net_amount,
    CAST(SUM(CASE WHEN settlement_type = 'SETTLEMENT' THEN actual_fee_amount ELSE 0.00 END) AS DECIMAL(18,2)) AS total_mdr_fees,
    CAST(SUM(CASE WHEN settlement_type = 'SETTLEMENT' THEN tax_amount ELSE 0.00 END) AS DECIMAL(18,2)) AS total_tax_amount,
    CAST(
        SUM(
            CASE
                WHEN settlement_type IN ('REFUND_REVERSAL', 'CHARGEBACK_REVERSAL') THEN ABS(net_settled)
                ELSE 0.00
            END
        ) AS DECIMAL(18,2)
    ) AS total_reversals_amount,
    CAST(SUM(fee_variance) AS DECIMAL(18,2)) AS total_fee_variance,
    CAST(SUM(CASE WHEN recon_status = 'MATCHED' THEN 1 ELSE 0 END) AS BIGINT) AS matched_count,
    CAST(SUM(CASE WHEN recon_status = 'LATE_SETTLEMENT' THEN 1 ELSE 0 END) AS BIGINT) AS late_settlement_count,
    CAST(SUM(CASE WHEN recon_status = 'FEE_VARIANCE' THEN 1 ELSE 0 END) AS BIGINT) AS fee_variance_count,
    CAST(SUM(CASE WHEN recon_status = 'REVERSED' THEN 1 ELSE 0 END) AS BIGINT) AS reversed_count,
    CAST(SUM(CASE WHEN recon_status = 'UNSETTLED' THEN 1 ELSE 0 END) AS BIGINT) AS unsettled_count,
    CAST(
        ROUND(
            (SUM(CASE WHEN recon_status IN ('MATCHED', 'LATE_SETTLEMENT') THEN 1 ELSE 0 END) * 100.0)
            / NULLIF(COUNT(*), 0),
            2
        ) AS DECIMAL(6,2)
    ) AS line_match_rate_pct,
    CAST(
        ROUND(
            (COUNT(DISTINCT CASE WHEN recon_status IN ('MATCHED', 'LATE_SETTLEMENT') THEN order_id END) * 100.0)
            / NULLIF(COUNT(DISTINCT order_id), 0),
            2
        ) AS DECIMAL(6,2)
    ) AS order_match_rate_pct
FROM base
GROUP BY
    recon_date,
    merchant_id
