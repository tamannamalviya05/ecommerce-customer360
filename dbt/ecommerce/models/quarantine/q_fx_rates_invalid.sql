{{ config(materialized='view') }}

WITH extracted AS (

    SELECT
        {{ extract_fx_rate_fields() }},

        {{ generate_fx_rate_source_id(
            'RAW_PAYLOAD'
        ) }} AS fx_rate_id,

        RAW_PAYLOAD AS raw_payload,
        _BATCH_ID AS source_batch_id,
        _INGESTED_AT AS source_ingested_at

    FROM {{ source('bronze', 'raw_fx_rates') }}

),

validated AS (

    SELECT
        *,
        {{ validate_fx_rate() }} AS validation_rule

    FROM extracted

)

SELECT
    'RAW_FX_RATES' AS source_table,

    fx_rate_id AS source_record_id,

    raw_payload,
    validation_rule,

    'FX Rates failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,
    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_FX_RATES'",
        "source_batch_id",
        "fx_rate_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM validated

WHERE validation_rule IS NOT NULL
