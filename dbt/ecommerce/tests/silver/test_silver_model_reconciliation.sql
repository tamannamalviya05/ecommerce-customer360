
WITH model_counts AS (

    SELECT
        'dim_customer' AS model_name,
        COUNT(*) AS total_rows,
        COUNT(DISTINCT customer_key) AS unique_keys
    FROM {{ ref('dim_customer') }}

    UNION ALL

    SELECT
        'dim_product',
        COUNT(*),
        COUNT(DISTINCT product_key)
    FROM {{ ref('dim_product') }}

    UNION ALL

    SELECT
        'dim_date',
        COUNT(*),
        COUNT(DISTINCT date_key)
    FROM {{ ref('dim_date') }}

    UNION ALL

    SELECT
        'dim_channel',
        COUNT(*),
        COUNT(DISTINCT channel_key)
    FROM {{ ref('dim_channel') }}

    UNION ALL

    SELECT
        'dim_promotion',
        COUNT(*),
        COUNT(DISTINCT promotion_key)
    FROM {{ ref('dim_promotion') }}

    UNION ALL

    SELECT
        'fact_order',
        COUNT(*),
        COUNT(DISTINCT order_key)
    FROM {{ ref('fact_order') }}

    UNION ALL

    SELECT
        'fact_payment',
        COUNT(*),
        COUNT(DISTINCT payment_key)
    FROM {{ ref('fact_payment') }}

    UNION ALL

    SELECT
        'fact_clickstream',
        COUNT(*),
        COUNT(DISTINCT clickstream_key)
    FROM {{ ref('fact_clickstream') }}

)

SELECT
    model_name,
    total_rows,
    unique_keys

FROM model_counts

WHERE total_rows = 0
   OR total_rows <> unique_keys
