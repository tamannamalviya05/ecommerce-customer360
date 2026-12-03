{{ config(
    materialized='view',
    schema='quarantine',
    alias='q_order_items_invalid'
) }}

WITH bronze_order_items AS (

    SELECT
        *,
        CASE
            WHEN RAW_PAYLOAD:payload:op::STRING = 'd'
                THEN RAW_PAYLOAD:payload:before
            ELSE RAW_PAYLOAD:payload:after
        END AS order_item_data

    FROM {{ source('bronze', 'raw_cdc_order_items') }}

),

extracted AS (

    SELECT
        {{ extract_order_item_fields() }},
        RAW_PAYLOAD AS raw_payload,

        order_item_data:order_item_id::STRING
            AS original_order_item_id

    FROM bronze_order_items

),

references_checked AS (

    SELECT
        e.*,
        o.order_id AS known_order_id,
        p.product_id AS known_product_id

    FROM extracted e

    LEFT JOIN {{ ref('int_known_orders') }} o
        ON e.order_id = o.order_id

    LEFT JOIN {{ ref('int_known_products') }} p
        ON e.product_id = p.product_id

),

validated AS (

    SELECT
        e.*,

        CASE
            WHEN c.cdc_event_id IS NOT NULL
                THEN 'CONFLICTING_CDC_EVENT_ID'
            ELSE {{ validate_order_item() }}
        END AS validation_rule

    FROM references_checked e

    LEFT JOIN {{ ref('int_order_item_cdc_conflicts') }} c
        ON e.batch_id = c.cdc_event_id

),

invalid_records AS (

    SELECT
        'RAW_CDC_ORDER_ITEMS' AS source_table,

        original_order_item_id AS source_record_id,

        raw_payload,
        validation_rule,

        'Order Items CDC failed validation: '
            || validation_rule AS failure_reason,

        batch_id AS source_batch_id,

        ingested_at AS source_ingested_at

    FROM validated

    WHERE validation_rule IS NOT NULL

)

SELECT
    *,
    {{ generate_quarantine_key(
        "'RAW_CDC_ORDER_ITEMS'",
        "source_batch_id",
        "source_record_id",
        "raw_payload",
        "validation_rule"
    ) }} AS quarantine_key

FROM invalid_records
