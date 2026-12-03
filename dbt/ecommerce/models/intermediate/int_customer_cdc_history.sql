
{{ config(
    materialized='view',
    schema='staging',
    alias='int_customer_cdc_history'
) }}

WITH bronze_customers AS (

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
        END AS customer_data

    FROM {{ ref('int_effective_customers') }}

),

extracted AS (

    SELECT
        {{ extract_customer_fields() }},
        RAW_PAYLOAD AS raw_payload,
        _REPLAY_BATCH_ID AS replay_batch_id

    FROM bronze_customers

),

validated AS (

    SELECT
        *,
        {{ validate_customer() }} AS validation_rule

    FROM extracted

),

valid_events AS (

    SELECT v.*

    FROM validated v

    WHERE v.validation_rule IS NULL

      AND NOT EXISTS (

          SELECT 1

          FROM {{ ref('int_customer_cdc_conflicts') }} c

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
    customer_id::NUMBER(38, 0) AS customer_id,
    first_name,
    last_name,
    email,
    city,
    country,
    created_at,
    updated_at,
    cdc_operation,

    CASE
        WHEN cdc_operation = 'd' THEN TRUE
        ELSE FALSE
    END AS is_deleted,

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
    replay_batch_id,

    replay_batch_id IS NOT NULL AS is_replayed

FROM deduplicated
