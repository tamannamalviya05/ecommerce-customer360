{{ config(materialized='view') }}

WITH bronze_orders AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID,

        CASE
            WHEN RAW_PAYLOAD:payload:op::STRING = 'd'
                THEN RAW_PAYLOAD:payload:before
            ELSE RAW_PAYLOAD:payload:after
        END AS order_data

    FROM {{ source('bronze', 'raw_cdc_orders') }}

),

extracted AS (

    SELECT
        {{ extract_order_fields() }},

        order_data:order_id::STRING
            AS original_order_id,

        RAW_PAYLOAD AS raw_payload

    FROM bronze_orders

),

customer_checked AS (

    SELECT
        e.*,
        k.customer_id AS known_customer_id

    FROM extracted e

    LEFT JOIN {{ ref('int_known_customers') }} k
        ON e.customer_id = k.customer_id

),

validated AS (

    SELECT
        e.*,

        CASE
            WHEN c.cdc_event_id IS NOT NULL
                THEN 'CONFLICTING_CDC_EVENT_ID'

            ELSE {{ validate_order() }}

        END AS validation_rule

    FROM customer_checked e

    LEFT JOIN {{ ref('int_order_cdc_conflicts') }} c
        ON e.batch_id = c.cdc_event_id

),

invalid_records AS (

    SELECT
        original_order_id AS source_record_id,
        raw_payload,
        validation_rule,
        batch_id AS source_batch_id,
        ingested_at AS source_ingested_at

    FROM validated

    WHERE validation_rule IS NOT NULL

)

SELECT
    'RAW_CDC_ORDERS' AS source_table,
    source_record_id,
    raw_payload,
    validation_rule,

    'Orders CDC failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,
    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_CDC_ORDERS'",
        "source_batch_id",
        "source_record_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM invalid_records
