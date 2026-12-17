SELECT
    COUNT(*) AS actual_rows
FROM {{ ref('dim_promotion') }}
WHERE promotion_key = -1
  AND promotion_id = '-1'
  AND is_unknown = TRUE
HAVING COUNT(*) <> 1
