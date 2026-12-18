SELECT
    customer_id,
    kpi_date,
    COUNT(*) AS duplicate_count

FROM {{ ref('gold_conversion_rate') }}

GROUP BY
    customer_id,
    kpi_date

HAVING COUNT(*) > 1
