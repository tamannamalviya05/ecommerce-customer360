{{ config(
    materialized='view',
    schema='staging',
    alias='int_order_cdc_history'
) }}

WITH bronze_orders AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID,
        _REPLAY_BATCH_ID,

        CASE
            WHEN RAW_PAYLOAD:payload:op::STRING = 'd'
                THEN RAW_PAYLOAD:payload:before
            ELSE RAW_PAYLOAD:payload:after
        END AS order_data

    FROM {{ ref('int_effective_orders') }}

),

extracted AS (

    SELECT
        {{ extract_order_fields() }},
        RAW_PAYLOAD AS raw_payload,
        _REPLAY_BATCH_ID AS replay_batch_id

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
        *,
        {{ validate_order() }} AS validation_rule

    FROM customer_checked

),

valid_events AS (

    SELECT v.*

    FROM validated v

    WHERE v.validation_rule IS NULL

      AND NOT EXISTS (

          SELECT 1
          FROM {{ ref('int_order_cdc_conflicts') }} c
          WHERE c.cdc_event_id = v.batch_id

      )

),

deduplicated AS (

    SELECT *

    FROM valid_events

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY batch_id, raw_payload
        ORDER BY ingested_at DESC NULLS LAST
    ) = 1

)

SELECT
    order_id::NUMBER(38, 0) AS order_id,
    customer_id,
    order_status,
    total_amount,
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
