SELECT
    customer_id,
    kpi_date,
    observation_start,
    observation_days,
    first_order_date,
    last_order_date,
    total_orders,
    total_revenue,
    aov,
    annual_purchase_frequency,
    prediction_horizon_days,
    has_purchase_history,
    clv_estimate

FROM {{ ref('gold_customer_lifetime_value') }}

WHERE observation_days <= 0

    OR observation_start > kpi_date

    OR observation_days <> DATEDIFF(
        'day',
        observation_start,
        kpi_date
    ) + 1

    OR total_orders < 0

    OR total_revenue < 0

    OR aov < 0

    OR annual_purchase_frequency < 0

    OR clv_estimate < 0

    OR prediction_horizon_days <> 365

    OR has_purchase_history <> (total_orders > 0)

    OR (
        total_orders = 0
        AND (
            total_revenue <> 0
            OR aov <> 0
            OR annual_purchase_frequency <> 0
            OR clv_estimate <> 0
            OR first_order_date IS NOT NULL
            OR last_order_date IS NOT NULL
        )
    )

    OR (
        total_orders > 0
        AND (
            first_order_date IS NULL
            OR last_order_date IS NULL
            OR first_order_date > last_order_date
            OR first_order_date < observation_start
            OR last_order_date > kpi_date
        )
    )

    OR aov <> COALESCE(
        ROUND(
            total_revenue * 1.0
            / NULLIF(total_orders, 0),
            2
        ),
        0
    )

    OR annual_purchase_frequency <> ROUND(
        total_orders * 365.0
        / NULLIF(observation_days, 0),
        4
    )

    OR clv_estimate <> ROUND(
        total_revenue * 365.0
        / NULLIF(observation_days, 0),
        2
    )
