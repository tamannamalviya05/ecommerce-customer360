WITH fact_source_dates AS (

    SELECT
        'FACT_ORDER' AS fact_name,

        TO_JSON(
            ARRAY_CONSTRUCT(
                oi.order_id,
                oi.order_item_id
            )
        ) AS source_identity,

        CONVERT_TIMEZONE(
            'UTC',
            o.created_at
        )::DATE AS fact_date

    FROM {{ ref('stg_order_items') }} AS oi

    LEFT JOIN {{ ref('stg_orders') }} AS o
        ON oi.order_id = o.order_id

    UNION ALL

    SELECT
        'FACT_PAYMENT',

        payment_id::VARCHAR,

        CONVERT_TIMEZONE(
            'UTC',
            transaction_timestamp
        )::DATE

    FROM {{ ref('stg_payments') }}

    UNION ALL

    SELECT
        'FACT_CLICKSTREAM',

        event_id::VARCHAR,

        CONVERT_TIMEZONE(
            'UTC',
            event_timestamp
        )::DATE

    FROM {{ ref('stg_clickstream') }}

),

date_lookup AS (

    SELECT
        f.fact_name,
        f.source_identity,
        f.fact_date,
        d.date_key

    FROM fact_source_dates AS f

    LEFT JOIN {{ ref('dim_date') }} AS d
        ON f.fact_date = d.full_date
        AND d.is_unknown = FALSE

)

SELECT
    fact_name,
    source_identity,
    fact_date,
    date_key,

    CASE
        WHEN fact_date IS NULL
            THEN 'MISSING_SOURCE_DATE'

        WHEN date_key IS NULL
            THEN 'DATE_NOT_FOUND'

        WHEN date_key <= 0
            THEN 'INVALID_DATE_KEY'
    END AS validation_error

FROM date_lookup

WHERE fact_date IS NULL
    OR date_key IS NULL
    OR date_key <= 0