{{ config(
    materialized='table',
    schema='gold',
    alias='gold_cart_abandonment'
) }}

WITH clickstream AS (

    SELECT
        session_id,
        customer_id,
        event_timestamp,
        event_date,
        is_add_to_cart,
        is_purchase

    FROM {{ ref('fact_clickstream') }}

    WHERE session_id IS NOT NULL
        AND TRIM(session_id) <> ''

),

session_level AS (

    SELECT
        session_id,
        customer_id,

        MIN(
            CASE
                WHEN is_add_to_cart = TRUE
                THEN event_timestamp
            END
        ) AS first_cart_at,

        MIN(
            CASE
                WHEN is_add_to_cart = TRUE
                THEN event_date
            END
        ) AS cart_date,

        MAX(
            CASE
                WHEN is_purchase = TRUE
                THEN event_timestamp
            END
        ) AS last_purchase_at

    FROM clickstream

    GROUP BY
        session_id,
        customer_id

),

eligible_carts AS (

    SELECT
        session_id,
        customer_id,
        cart_date,

        CASE
            WHEN last_purchase_at > first_cart_at
            THEN 1
            ELSE 0
        END AS is_completed

    FROM session_level

    WHERE first_cart_at IS NOT NULL

),

customer_daily AS (

    SELECT
        customer_id,
        cart_date AS kpi_date,
        COUNT(*) AS total_carts,
        SUM(is_completed) AS completed_carts,
        COUNT(*) - SUM(is_completed) AS abandoned_carts

    FROM eligible_carts

    GROUP BY
        customer_id,
        cart_date

)

SELECT
    customer_id,
    kpi_date,
    total_carts,
    completed_carts,
    abandoned_carts,

    ROUND(
        abandoned_carts * 100.0
        / NULLIF(total_carts, 0),
        2
    ) AS cart_abandonment_pct

FROM customer_daily
