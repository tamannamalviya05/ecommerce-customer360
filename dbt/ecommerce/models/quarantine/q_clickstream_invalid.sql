{{ config(materialized='view') }}

WITH extracted AS (

    SELECT
        {{ extract_clickstream_fields() }},

        RAW_PAYLOAD:event_id::STRING AS original_event_id,
        RAW_PAYLOAD AS raw_payload,
        _BATCH_ID AS source_batch_id,
        _INGESTED_AT AS source_ingested_at

    FROM {{ source('bronze', 'raw_clickstream') }}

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

        {{ validate_clickstream() }} AS record_validation_rule

    FROM product_checked

),
invalid_records AS (

    SELECT
        original_event_id,
        raw_payload,
        source_batch_id,
        source_ingested_at,

        COALESCE(
            record_validation_rule,

            CASE
                WHEN NULLIF(event_id, '') IS NOT NULL
                    AND event_id_count > 1
                    THEN 'DUPLICATE_EVENT_ID'
            END

        ) AS validation_rule

    FROM validated

)

SELECT
    'RAW_CLICKSTREAM' AS source_table,

    original_event_id AS source_record_id,

    raw_payload,

    validation_rule,

    'Clickstream failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,

    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_CLICKSTREAM'",
        "source_batch_id",
        "original_event_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM invalid_records

WHERE validation_rule IS NOT NULL
