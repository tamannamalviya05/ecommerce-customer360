SELECT
    product_id,
    COUNT_IF(is_current = TRUE) AS current_versions
FROM {{ ref('dim_product') }}
WHERE is_unknown = FALSE
GROUP BY product_id
HAVING COUNT_IF(is_current = TRUE) <> 1
