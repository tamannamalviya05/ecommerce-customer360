
{{ config(
    materialized='view',
    schema='staging',
    alias='int_order_cdc_blocked'
) }}

WITH invalid_events AS (

    SELECT
        TRY_TO_DECIMAL(
            source_record_id, 38, 12
        ) AS order_id,

        source_batch_id AS cdc_event_id,

        TRY_TO_NUMBER(
            SPLIT_PART(source_batch_id, '-', -2)
        ) AS kafka_partition,

        TRY_TO_NUMBER(
            SPLIT_PART(source_batch_id, '-', -1)
        ) AS kafka_offset,

        validation_rule

    FROM {{ ref('q_orders_invalid') }}

),

successfully_replayed_events AS (

    SELECT DISTINCT
        order_id,
        cdc_event_id

    FROM {{ ref('int_order_cdc_history') }}

    WHERE is_replayed = TRUE
      AND replay_batch_id IS NOT NULL

),

unresolved_invalid_events AS (

    SELECT i.*

    FROM invalid_events i

    WHERE NOT EXISTS (

        SELECT 1

        FROM successfully_replayed_events r

        WHERE r.order_id = i.order_id
          AND r.cdc_event_id = i.cdc_event_id

          AND i.validation_rule
              <> 'CONFLICTING_CDC_EVENT_ID'

    )

),

latest_valid_events AS (

    SELECT
        order_id,
        kafka_partition,
        kafka_offset

    FROM {{ ref('int_order_cdc_history') }}

    QUALIFY ROW_NUMBER() OVER (

        PARTITION BY order_id

        ORDER BY kafka_offset DESC NULLS LAST

    ) = 1

),

blocked_orders AS (

    SELECT DISTINCT
        i.order_id::NUMBER(38, 0) AS order_id

    FROM unresolved_invalid_events i

    LEFT JOIN latest_valid_events v
        ON i.order_id = v.order_id

    WHERE i.order_id > 0
      AND i.order_id = TRUNC(i.order_id)

      AND (
          v.order_id IS NULL

          OR NOT REGEXP_LIKE(
              COALESCE(i.cdc_event_id, ''),
              'ecommerce[.]ecommerce[.]orders-[0-9]+-[0-9]+'
          )

          OR i.kafka_partition IS NULL
          OR i.kafka_offset IS NULL
          OR v.kafka_partition IS NULL
          OR v.kafka_offset IS NULL
          OR i.kafka_partition <> v.kafka_partition
          OR i.kafka_offset >= v.kafka_offset
      )

)

SELECT *
FROM blocked_orders
