WITH clickstream AS (

    SELECT
        session_id,
        customer_id,
        event_date,
        is_purchase

    FROM {{ ref('fact_clickstream') }}

    WHERE session_id IS NOT NULL
        AND TRIM(session_id) <> ''

),

session_level AS (

    SELECT
        session_id,
        customer_id,

        MIN(event_date) AS session_date,

        MAX(
            CASE
                WHEN is_purchase = TRUE THEN 1
                ELSE 0
            END
        ) AS is_converted

    FROM clickstream

    GROUP BY
        session_id,
        customer_id

),

customer_daily AS (

    SELECT
        customer_id,
        session_date AS kpi_date,

        COUNT(*) AS total_sessions,

        SUM(is_converted) AS converted_sessions,

        COUNT(*) - SUM(is_converted)
            AS non_converted_sessions

    FROM session_level

    GROUP BY
        customer_id,
        session_date

)

SELECT
    customer_id,
    kpi_date,
    total_sessions,
    converted_sessions,
    non_converted_sessions,

    ROUND(
        converted_sessions * 100.0
        / NULLIF(total_sessions, 0),
        2
    ) AS conversion_rate_pct

FROM customer_daily