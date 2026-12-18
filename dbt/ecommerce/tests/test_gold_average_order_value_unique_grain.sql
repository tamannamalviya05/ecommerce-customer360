SELECT
    customer_id,
    kpi_date,
    COUNT(*) AS duplicate_count

FROM {{ ref('gold_average_order_value') }}

GROUP BY
    customer_id,
    kpi_date

HAVING COUNT(*) > 1
