{{ config(
    materialized='table',
    schema='gold',
    alias='gold_customer_lifetime_value'
) }}

WITH observation_window AS (

    SELECT
        MIN(TO_DATE(order_created_at))
            AS observation_start,

        MAX(TO_DATE(order_created_at))
            AS observation_end,

        DATEDIFF(
            'day',
            MIN(TO_DATE(order_created_at)),
            MAX(TO_DATE(order_created_at))
        ) + 1 AS observation_days

    FROM {{ ref('fact_order') }}

),

customers AS (

    SELECT DISTINCT
        customer_id

    FROM {{ ref('dim_customer') }}

    WHERE is_current = TRUE
        AND is_unknown = FALSE
        AND is_deleted = FALSE

),

order_level AS (

    SELECT
        order_id,
        customer_id,

        MAX(order_status) AS order_status,

        MIN(TO_DATE(order_created_at))
            AS order_date,

        SUM(net_amount) AS order_revenue

    FROM {{ ref('fact_order') }}

    GROUP BY
        order_id,
        customer_id

),

refunded_orders AS (

    SELECT DISTINCT
        order_id,
        customer_id

    FROM {{ ref('fact_payment') }}

    WHERE refund_amount > 0

),

eligible_orders AS (

    SELECT
        o.order_id,
        o.customer_id,
        o.order_date,
        o.order_revenue

    FROM order_level o

    LEFT JOIN refunded_orders r
        ON o.order_id = r.order_id
        AND o.customer_id = r.customer_id

    WHERE o.order_status = 'DELIVERED'
        AND r.order_id IS NULL

),

customer_history AS (

    SELECT
        customer_id,

        MIN(order_date) AS first_order_date,

        MAX(order_date) AS last_order_date,

        COUNT(*) AS total_orders,

        SUM(order_revenue) AS total_revenue

    FROM eligible_orders

    GROUP BY customer_id

),

customer_metrics AS (

    SELECT
        c.customer_id,

        w.observation_end AS kpi_date,

        w.observation_start,

        w.observation_days,

        h.first_order_date,

        h.last_order_date,

        COALESCE(h.total_orders, 0)
            AS total_orders,

        COALESCE(h.total_revenue, 0)
            AS total_revenue

    FROM customers c

    LEFT JOIN customer_history h
        ON c.customer_id = h.customer_id

    CROSS JOIN observation_window w

)

SELECT
    customer_id,

    kpi_date,

    observation_start,

    observation_days,

    first_order_date,

    last_order_date,

    total_orders,

    total_revenue,

    COALESCE(
        ROUND(
            total_revenue * 1.0
            / NULLIF(total_orders, 0),
            2
        ),
        0
    ) AS aov,

    ROUND(
        total_orders * 365.0
        / NULLIF(observation_days, 0),
        4
    ) AS annual_purchase_frequency,

    365 AS prediction_horizon_days,

    total_orders > 0
        AS has_purchase_history,

    ROUND(
        total_revenue * 365.0
        / NULLIF(observation_days, 0),
        2
    ) AS clv_estimate

FROM customer_metrics
