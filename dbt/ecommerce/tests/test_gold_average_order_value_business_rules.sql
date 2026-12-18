SELECT
    customer_id,
    kpi_date,
    total_orders,
    total_revenue,
    aov

FROM {{ ref('gold_average_order_value') }}

WHERE
    total_orders <= 0

    OR total_revenue < 0

    OR aov < 0

    OR aov <> ROUND(
        total_revenue * 1.0
        / NULLIF(total_orders, 0),
        2
    )
