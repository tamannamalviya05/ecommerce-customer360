
{{ config(materialized='view') }}

WITH bronze_customers AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID,

        CASE
            WHEN RAW_PAYLOAD:payload:op::STRING = 'd'
                THEN RAW_PAYLOAD:payload:before
            ELSE RAW_PAYLOAD:payload:after
        END AS customer_data

    FROM {{ source('bronze', 'raw_cdc_customers') }}

),

extracted AS (

    SELECT
        {{ extract_customer_fields() }},

        customer_data:customer_id::STRING
            AS original_customer_id,

        RAW_PAYLOAD AS raw_payload

    FROM bronze_customers

),

validated AS (

    SELECT
        e.*,

        CASE

            WHEN c.cdc_event_id IS NOT NULL
                THEN 'CONFLICTING_CDC_EVENT_ID'

            ELSE {{ validate_customer() }}

        END AS validation_rule

    FROM extracted e

    LEFT JOIN {{ ref('int_customer_cdc_conflicts') }} c
        ON e.batch_id = c.cdc_event_id

),

invalid_records AS (

    SELECT
        original_customer_id AS source_record_id,
        raw_payload,
        validation_rule,
        batch_id AS source_batch_id,
        ingested_at AS source_ingested_at

    FROM validated

    WHERE validation_rule IS NOT NULL

)

SELECT
    'RAW_CDC_CUSTOMERS' AS source_table,
    source_record_id,
    raw_payload,
    validation_rule,

    'Customer CDC failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,
    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_CDC_CUSTOMERS'",
        "source_batch_id",
        "source_record_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM invalid_records
