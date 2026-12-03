{{ config(materialized='view') }}

WITH extracted AS (

    SELECT

        {{ extract_payment_fields() }},

        RAW_PAYLOAD:payment_id::STRING
            AS original_payment_id,

        RAW_PAYLOAD AS raw_payload,

        _BATCH_ID AS source_batch_id,

        _INGESTED_AT AS source_ingested_at

    FROM {{ source('bronze', 'raw_payments') }}

),

order_checked AS (

    SELECT
        p.*,
        o.order_id AS known_order_id,
        oc.customer_id AS known_order_customer_id

    FROM extracted p

    LEFT JOIN {{ ref('int_known_orders') }} o
        ON REGEXP_LIKE(p.order_id, '^[0-9]+$')
        AND TRY_TO_NUMBER(p.order_id, 38, 0) = o.order_id

    LEFT JOIN {{ ref('int_known_order_customers') }} oc
        ON o.order_id = oc.order_id
        AND p.customer_id = oc.customer_id

),

customer_checked AS (

    SELECT
        p.*,
        c.customer_id AS known_customer_id

    FROM order_checked p

    LEFT JOIN {{ ref('int_known_customers') }} c
        ON p.customer_id = c.customer_id

),

validated AS (

    SELECT
        original_payment_id,
        raw_payload,
        source_batch_id,
        source_ingested_at,
        {{ validate_payment() }} AS validation_rule

    FROM customer_checked

)

SELECT
    'RAW_PAYMENTS' AS source_table,

    original_payment_id AS source_record_id,

    raw_payload,

    validation_rule,

    'Payment failed validation: ' || validation_rule
        AS failure_reason,

    source_batch_id,

    source_ingested_at,

    {{ generate_quarantine_key(
        "'RAW_PAYMENTS'",
        "source_batch_id",
        "original_payment_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM validated

WHERE validation_rule IS NOT NULL
