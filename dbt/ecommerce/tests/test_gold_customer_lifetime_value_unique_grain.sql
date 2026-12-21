SELECT
    customer_id,
    kpi_date,
    COUNT(*) AS record_count

FROM {{ ref('gold_customer_lifetime_value') }}

GROUP BY
    customer_id,
    kpi_date

HAVING COUNT(*) > 1
