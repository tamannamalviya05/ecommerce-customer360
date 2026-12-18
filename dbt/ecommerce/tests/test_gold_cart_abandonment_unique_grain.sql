SELECT
    customer_id,
    kpi_date,
    COUNT(*) AS row_count

FROM {{ ref('gold_cart_abandonment') }}

GROUP BY
    customer_id,
    kpi_date

HAVING COUNT(*) > 1
