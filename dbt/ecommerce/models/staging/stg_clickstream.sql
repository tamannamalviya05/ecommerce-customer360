{{ config(
    materialized='view',
    schema='staging',
    alias='stg_clickstream'
) }}

WITH extracted AS (

    SELECT
        {{ extract_clickstream_fields() }},

        _INGESTED_AT AS ingested_at,
        _SOURCE_SYSTEM AS source_system,
        _BATCH_ID AS batch_id

    FROM {{ ref('int_effective_clickstream') }}

),

duplicate_checked AS (

    SELECT
        *,
        COUNT(*) OVER (
            PARTITION BY event_id
        ) AS event_id_count

    FROM extracted

),

customer_checked AS (

    SELECT
        e.*,
        c.customer_id AS known_customer_id

    FROM duplicate_checked e

    LEFT JOIN {{ ref('int_known_customers') }} c
        ON e.customer_id = c.customer_id

),

product_checked AS (

    SELECT
        e.*,
        p.product_id AS known_product_id

    FROM customer_checked e

    LEFT JOIN {{ ref('int_known_products') }} p
        ON e.product_id = p.product_id

),

validated AS (

    SELECT
        *,

        {{ validate_clickstream() }} AS validation_rule

    FROM product_checked

),

valid_records AS (

    SELECT *
    FROM validated

    WHERE validation_rule IS NULL
        AND event_id_count = 1

)

SELECT
    event_id,
    session_id,
    customer_id::NUMBER(38, 0) AS customer_id,
    product_id::NUMBER(38, 0) AS product_id,
    event_type,
    event_timestamp,
    page_url,
    device_type,
    referrer,
    ingested_at,
    source_system,
    batch_id

FROM valid_records
