-- Singular test: verifies merchant_fee_history has no overlapping SCD Type 2 windows
-- and at most one active (is_current = TRUE) row per merchant.

WITH ordered_windows AS (
    SELECT
        merchant_id,
        valid_from,
        valid_to,
        is_current,
        LEAD(valid_from) OVER (
            PARTITION BY merchant_id
            ORDER BY valid_from ASC
        ) AS next_valid_from
    FROM {{ ref('stg_merchant_fee_history') }}
),

window_overlaps AS (
    SELECT
        merchant_id,
        'OVERLAPPING_WINDOW' AS violation_type
    FROM ordered_windows
    WHERE next_valid_from IS NOT NULL
      AND (valid_to IS NULL OR valid_to > next_valid_from)
),

multiple_current AS (
    SELECT
        merchant_id,
        'MULTIPLE_CURRENT_ROWS' AS violation_type
    FROM {{ ref('stg_merchant_fee_history') }}
    WHERE is_current = TRUE
    GROUP BY merchant_id
    HAVING COUNT(*) > 1
)

SELECT * FROM window_overlaps
UNION ALL
SELECT * FROM multiple_current
