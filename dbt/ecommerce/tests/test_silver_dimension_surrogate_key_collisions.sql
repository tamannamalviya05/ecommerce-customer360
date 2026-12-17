WITH customer_identities AS (

    SELECT DISTINCT
        customer_id,

        TO_CHAR(
            CONVERT_TIMEZONE('UTC', created_at),
            'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'
        ) AS canonical_timestamp

    FROM {{ ref('stg_customers') }}

),

product_identities AS (

    SELECT DISTINCT
        product_id,

        TO_CHAR(
            CONVERT_TIMEZONE('UTC', updated_at),
            'YYYY-MM-DD"T"HH24:MI:SS.FF9"Z"'
        ) AS canonical_timestamp

    FROM {{ ref('stg_vendor_catalog') }}

),

channel_identities AS (

    SELECT DISTINCT
        LOWER(TRIM(referrer)) AS channel_code

    FROM {{ ref('stg_clickstream') }}

    UNION

    SELECT DISTINCT
        LOWER(TRIM(channel)) AS channel_code

    FROM {{ ref('stg_ad_spend') }}

),

customer_keys AS (

    SELECT
        'DIM_CUSTOMER' AS dimension_name,

        {{ generate_surrogate_key(
            'DIM_CUSTOMER',
            ['customer_id', 'canonical_timestamp']
        ) }} AS surrogate_key,

        (
            customer_id IS NULL
            OR canonical_timestamp IS NULL
        ) AS has_missing_identity

    FROM customer_identities

),

product_keys AS (

    SELECT
        'DIM_PRODUCT' AS dimension_name,

        {{ generate_surrogate_key(
            'DIM_PRODUCT',
            ['product_id', 'canonical_timestamp']
        ) }} AS surrogate_key,

        (
            product_id IS NULL
            OR canonical_timestamp IS NULL
        ) AS has_missing_identity

    FROM product_identities

),

channel_keys AS (

    SELECT
        'DIM_CHANNEL' AS dimension_name,

        {{ generate_surrogate_key(
            'DIM_CHANNEL',
            ['channel_code']
        ) }} AS surrogate_key,

        (
            channel_code IS NULL
            OR channel_code = ''
        ) AS has_missing_identity

    FROM channel_identities

),

combined AS (

    SELECT * FROM customer_keys

    UNION ALL

    SELECT * FROM product_keys

    UNION ALL

    SELECT * FROM channel_keys

),

validation AS (

    SELECT
        dimension_name,

        COUNT(*) AS total_identities,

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

    GROUP BY dimension_name

)

SELECT *
FROM validation

WHERE total_identities <> distinct_surrogate_keys
    OR missing_identities <> 0
    OR invalid_surrogate_keys <> 0