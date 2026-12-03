{{ config(materialized='view') }}

WITH extracted AS (

    SELECT
        {{ extract_ad_spend_fields() }},

        RAW_PAYLOAD:spend_id::STRING AS original_spend_id,
        RAW_PAYLOAD AS raw_payload,
        _BATCH_ID AS source_batch_id,
        _INGESTED_AT AS source_ingested_at

    FROM {{ source('bronze', 'raw_ad_spend') }}

),

validated AS (

    SELECT
        original_spend_id,
        raw_payload,
        source_batch_id,
        source_ingested_at,

        {{ validate_ad_spend() }} AS validation_rule

    FROM extracted

)

SELECT
    'RAW_AD_SPEND' AS source_table,

    original_spend_id AS source_record_id,

    raw_payload,

    validation_rule,

    'Ad Spend failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,

    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_AD_SPEND'",
        "source_batch_id",
        "original_spend_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM validated

WHERE validation_rule IS NOT NULL
