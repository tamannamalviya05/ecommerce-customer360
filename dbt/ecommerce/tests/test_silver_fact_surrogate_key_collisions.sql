WITH order_keys AS (

    SELECT
        'FACT_ORDER' AS fact_name,

        TO_JSON(
            ARRAY_CONSTRUCT(
                order_id,
                order_item_id
            )
        ) AS business_identity,

        {{ generate_surrogate_key(
            'FACT_ORDER',
            ['order_id', 'order_item_id']
        ) }} AS surrogate_key,

        (
            order_id IS NULL
            OR order_item_id IS NULL
        ) AS has_missing_identity

    FROM {{ ref('stg_order_items') }}

),

payment_keys AS (

    SELECT
        'FACT_PAYMENT' AS fact_name,

        TO_JSON(
            ARRAY_CONSTRUCT(payment_id)
        ) AS business_identity,

        {{ generate_surrogate_key(
            'FACT_PAYMENT',
            ['payment_id']
        ) }} AS surrogate_key,

        payment_id IS NULL AS has_missing_identity

    FROM {{ ref('stg_payments') }}

),

clickstream_keys AS (

    SELECT
        'FACT_CLICKSTREAM' AS fact_name,

        TO_JSON(
            ARRAY_CONSTRUCT(event_id)
        ) AS business_identity,

        {{ generate_surrogate_key(
            'FACT_CLICKSTREAM',
            ['event_id']
        ) }} AS surrogate_key,

        event_id IS NULL AS has_missing_identity

    FROM {{ ref('stg_clickstream') }}

),

combined AS (

    SELECT * FROM order_keys

    UNION ALL

    SELECT * FROM payment_keys

    UNION ALL

    SELECT * FROM clickstream_keys

),

validation AS (

    SELECT
        fact_name,

        COUNT(*) AS total_records,

        COUNT(DISTINCT business_identity)
            AS distinct_business_identities,

        COUNT(DISTINCT surrogate_key)
            AS distinct_surrogate_keys,

        COALESCE(
            COUNT_IF(has_missing_identity),
            0
        ) AS missing_identities,

        COALESCE(
            COUNT_IF(
                surrogate_key IS NULL
                OR surrogate_key <= 0
            ),
            0
        ) AS invalid_surrogate_keys

    FROM combined

    GROUP BY fact_name

)

SELECT *
FROM validation

WHERE total_records <> distinct_business_identities
    OR distinct_business_identities <> distinct_surrogate_keys
    OR missing_identities <> 0
    OR invalid_surrogate_keys <> 0