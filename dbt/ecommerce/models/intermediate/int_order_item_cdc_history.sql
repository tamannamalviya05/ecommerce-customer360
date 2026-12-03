{{ config(
    materialized='view',
    schema='staging',
    alias='int_order_item_cdc_history'
) }}

WITH effective_records AS (

    SELECT
        *,
        CASE
            WHEN RAW_PAYLOAD:payload:op::STRING = 'd'
                THEN RAW_PAYLOAD:payload:before
            ELSE RAW_PAYLOAD:payload:after
        END AS order_item_data

    FROM {{ ref('int_effective_order_items') }}

),

extracted AS (

    SELECT
        {{ extract_order_item_fields() }},
        RAW_PAYLOAD AS raw_payload,
        _REPLAY_BATCH_ID AS replay_batch_id

    FROM effective_records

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
        *,
        {{ validate_order_item() }} AS validation_rule

    FROM references_checked

),

valid_records AS (

    SELECT v.*

    FROM validated v

    LEFT JOIN {{ ref('int_order_item_cdc_conflicts') }} c
        ON v.batch_id = c.cdc_event_id

    WHERE v.validation_rule IS NULL
      AND c.cdc_event_id IS NULL

),

deduplicated AS (

    SELECT *

    FROM valid_records

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY batch_id, raw_payload
        ORDER BY ingested_at DESC
    ) = 1

)

SELECT
    order_item_id::NUMBER(38, 0) AS order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    discount_amount,
    tax_amount,
    shipping_amount,
    line_total,
    created_at,
    updated_at,
    cdc_operation,

    cdc_operation = 'd' AS is_deleted,

    source_ts_ns,
    source_file,
    source_position,
    source_row,
    event_ts_ms,
    ingested_at,
    source_system,
    batch_id,

    batch_id AS cdc_event_id,

    kafka_topic,
    kafka_partition,
    kafka_offset,
    raw_payload,
    replay_batch_id,
    replay_batch_id IS NOT NULL AS is_replayed

FROM deduplicated
