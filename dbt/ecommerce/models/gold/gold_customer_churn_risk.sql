{{ config(
    materialized='table',
    schema='gold',
    alias='gold_customer_churn_risk'
) }}

WITH reference_date AS (

    SELECT GREATEST_IGNORE_NULLS(

        (SELECT MAX(TO_DATE(order_created_at))
         FROM {{ ref('fact_order') }}),

        (SELECT MAX(event_date)
         FROM {{ ref('fact_clickstream') }})

    ) AS as_of_date

),

customers AS (

    SELECT
        customer_id,
        TO_DATE(created_at) AS registration_date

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
        MIN(TO_DATE(order_created_at)) AS order_date

    FROM {{ ref('fact_order') }}

    GROUP BY order_id, customer_id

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
        o.order_date

    FROM order_level o

    LEFT JOIN refunded_orders r
        ON o.order_id = r.order_id
        AND o.customer_id = r.customer_id

    WHERE o.order_status = 'DELIVERED'
        AND r.order_id IS NULL

),

purchase_features AS (

    SELECT
        o.customer_id,

        MAX(o.order_date) AS last_order_date,

        COUNT(*) AS total_eligible_orders,

        COALESCE(COUNT_IF(
            o.order_date BETWEEN
                DATEADD('day', -89, r.as_of_date)
                AND r.as_of_date
        ), 0) AS orders_last_90_days

    FROM eligible_orders o

    CROSS JOIN reference_date r

    GROUP BY o.customer_id

),

session_level AS (

    SELECT
        session_id,
        customer_id,
        MIN(event_date) AS session_date

    FROM {{ ref('fact_clickstream') }}

    WHERE session_id IS NOT NULL
        AND TRIM(session_id) <> ''
        AND customer_id IS NOT NULL
        AND customer_id <> -1

    GROUP BY session_id, customer_id

),

engagement_features AS (

    SELECT
        s.customer_id,

        MAX(s.session_date) AS last_session_date,

        COALESCE(COUNT_IF(
            s.session_date BETWEEN
                DATEADD('day', -29, r.as_of_date)
                AND r.as_of_date
        ), 0) AS sessions_last_30_days

    FROM session_level s

    CROSS JOIN reference_date r

    GROUP BY s.customer_id

),

customer_features AS (

    SELECT
        c.customer_id,

        r.as_of_date AS kpi_date,

        c.registration_date,

        DATEDIFF(
            'day',
            c.registration_date,
            r.as_of_date
        ) AS customer_tenure_days,

        p.last_order_date,

        e.last_session_date,

        DATEDIFF(
            'day',
            p.last_order_date,
            r.as_of_date
        ) AS days_since_last_order,

        DATEDIFF(
            'day',
            e.last_session_date,
            r.as_of_date
        ) AS days_since_last_session,

        COALESCE(p.orders_last_90_days, 0)
            AS orders_last_90_days,

        COALESCE(e.sessions_last_30_days, 0)
            AS sessions_last_30_days,

        COALESCE(p.total_eligible_orders, 0) > 0
            AS has_purchase_history

    FROM customers c

    LEFT JOIN purchase_features p
        ON c.customer_id = p.customer_id

    LEFT JOIN engagement_features e
        ON c.customer_id = e.customer_id

    CROSS JOIN reference_date r

),

risk_components AS (

    SELECT
        *,

        CASE
            WHEN NOT has_purchase_history THEN NULL
            WHEN days_since_last_order <= 30 THEN 0
            WHEN days_since_last_order <= 60 THEN 20
            WHEN days_since_last_order <= 89 THEN 40
            WHEN days_since_last_order <= 120 THEN 60
            ELSE 70
        END AS recency_score,

        CASE
            WHEN NOT has_purchase_history THEN NULL
            WHEN orders_last_90_days >= 2 THEN 0
            WHEN orders_last_90_days = 1 THEN 10
            ELSE 20
        END AS frequency_score,

        CASE
            WHEN NOT has_purchase_history THEN NULL
            WHEN sessions_last_30_days > 0 THEN 0
            ELSE 10
        END AS engagement_score

    FROM customer_features

),

risk_scores AS (

    SELECT
        *,

        recency_score
        + frequency_score
        + engagement_score AS churn_risk_score

    FROM risk_components

)

SELECT
    customer_id,
    kpi_date,
    registration_date,
    customer_tenure_days,
    last_order_date,
    last_session_date,
    days_since_last_order,
    days_since_last_session,
    orders_last_90_days,
    sessions_last_30_days,
    has_purchase_history,
    recency_score,
    frequency_score,
    engagement_score,
    churn_risk_score,

    CASE
        WHEN NOT has_purchase_history
            THEN 'NOT_APPLICABLE'

        WHEN churn_risk_score < 30
            THEN 'LOW'

        WHEN churn_risk_score < 70
            THEN 'MEDIUM'

        ELSE 'HIGH'

    END AS churn_risk_band

FROM risk_scores
