{{ config(
    materialized='table',
    schema='gold',
    alias='gold_average_order_value'
) }}

-- Aggregate order items to order grain.
WITH order_level AS (

    SELECT
        order_id,
        customer_id,

        MAX(order_status) AS order_status,

        MIN(TO_DATE(order_created_at)) AS order_date,

        SUM(net_amount) AS order_revenue

    FROM {{ ref('fact_order') }}

    GROUP BY
        order_id,
        customer_id

),

-- Identify orders with recorded positive refunds.
refunded_orders AS (

    SELECT DISTINCT
        order_id,
        customer_id

    FROM {{ ref('fact_payment') }}

    WHERE refund_amount > 0

),

-- Include delivered orders without recorded refunds.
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

-- Aggregate eligible orders at customer-date grain.
customer_daily AS (

    SELECT
        customer_id,
        order_date AS kpi_date,

        COUNT(*) AS total_orders,

        SUM(order_revenue) AS total_revenue

    FROM eligible_orders

    GROUP BY
        customer_id,
        order_date

)

-- Calculate daily customer average order value.
SELECT
    customer_id,
    kpi_date,
    total_orders,
    total_revenue,

    ROUND(
        total_revenue * 1.0
        / NULLIF(total_orders, 0),
        2
    ) AS aov

FROM customer_daily
