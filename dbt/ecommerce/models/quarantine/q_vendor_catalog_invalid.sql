{{ config(materialized='view') }}

WITH extracted AS (

    SELECT

        {{ extract_vendor_catalog_fields() }},

        RAW_PAYLOAD:product_id::STRING
            AS original_product_id,

        RAW_PAYLOAD AS raw_payload,
        _BATCH_ID AS source_batch_id,
        _INGESTED_AT AS source_ingested_at

    FROM {{ source('bronze', 'raw_vendor_catalog') }}

),

validated AS (

    SELECT
        original_product_id,
        raw_payload,
        source_batch_id,
        source_ingested_at,

        {{ validate_vendor_catalog() }}
            AS validation_rule

    FROM extracted

)

SELECT
    'RAW_VENDOR_CATALOG' AS source_table,

    original_product_id AS source_record_id,

    raw_payload,
    validation_rule,

    'Vendor Catalog failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,
    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_VENDOR_CATALOG'",
        "source_batch_id",
        "original_product_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM validated

WHERE validation_rule IS NOT NULL
