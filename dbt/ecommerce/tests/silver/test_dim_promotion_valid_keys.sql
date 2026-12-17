SELECT *
FROM {{ ref('dim_promotion') }}
WHERE (is_unknown AND promotion_key <> -1)
   OR (NOT is_unknown AND promotion_key <= 0)
   OR (NOT is_unknown AND campaign_id IS NULL)
