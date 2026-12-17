
SELECT
    customer_id,
    COUNT_IF(is_current) AS current_versions

FROM {{ ref('dim_customer') }}

WHERE is_unknown = FALSE

GROUP BY customer_id

HAVING COALESCE(COUNT_IF(is_current), 0) <> 1
