
{{ config(
    materialized='view',
    schema='staging',
    alias='int_effective_order_items'
) }}

WITH original_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID

    FROM {{ source('bronze', 'raw_cdc_order_items') }}

),

original_identities AS (

    SELECT
        _BATCH_ID AS cdc_event_id,
        COUNT(*) AS record_count

    FROM original_records

    GROUP BY _BATCH_ID

),

replayed_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID AS replay_batch_id,
        SOURCE_RECORD_ID,
        SOURCE_BATCH_ID,
        REPLAY_ID

    FROM {{ source('bronze', 'replayed_records') }}

    WHERE SOURCE_TABLE = 'RAW_CDC_ORDER_ITEMS'
      AND SOURCE_RECORD_ID IS NOT NULL
      AND SOURCE_BATCH_ID IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (

        PARTITION BY SOURCE_BATCH_ID

        ORDER BY
            _INGESTED_AT DESC NULLS LAST,
            REPLAY_ID DESC

    ) = 1

),

eligible_replays AS (

    SELECT r.*

    FROM replayed_records r

    INNER JOIN original_identities i
        ON r.SOURCE_BATCH_ID = i.cdc_event_id

    INNER JOIN original_records o
        ON r.SOURCE_BATCH_ID = o._BATCH_ID

    WHERE i.record_count = 1

      AND REGEXP_LIKE(
          r.SOURCE_BATCH_ID,
          'ecommerce[.]ecommerce[.]order_items-[0-9]+-[0-9]+'
      )

      AND r.RAW_PAYLOAD:payload:op::STRING
          = o.RAW_PAYLOAD:payload:op::STRING

      AND r.SOURCE_RECORD_ID =

          CASE
              WHEN o.RAW_PAYLOAD:payload:op::STRING = 'd'
              THEN o.RAW_PAYLOAD:payload:before:order_item_id::STRING
              ELSE o.RAW_PAYLOAD:payload:after:order_item_id::STRING
          END

      AND r.SOURCE_RECORD_ID =

          CASE
              WHEN r.RAW_PAYLOAD:payload:op::STRING = 'd'
              THEN r.RAW_PAYLOAD:payload:before:order_item_id::STRING
              ELSE r.RAW_PAYLOAD:payload:after:order_item_id::STRING
          END

      AND EQUAL_NULL(
          r.RAW_PAYLOAD:payload:source,
          o.RAW_PAYLOAD:payload:source
      )

      AND EQUAL_NULL(
          r.RAW_PAYLOAD:payload:ts_ms,
          o.RAW_PAYLOAD:payload:ts_ms
      )

),

unreplayed_originals AS (

    SELECT
        o.RAW_PAYLOAD,
        o._INGESTED_AT,
        o._SOURCE_SYSTEM,
        o._BATCH_ID,
        NULL::VARCHAR AS _REPLAY_BATCH_ID

    FROM original_records o

    WHERE NOT EXISTS (

        SELECT 1

        FROM eligible_replays r

        WHERE r.SOURCE_BATCH_ID = o._BATCH_ID

    )

),

corrected_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        SOURCE_BATCH_ID AS _BATCH_ID,
        replay_batch_id AS _REPLAY_BATCH_ID

    FROM eligible_replays

)

SELECT *
FROM unreplayed_originals

UNION ALL

SELECT *
FROM corrected_records
