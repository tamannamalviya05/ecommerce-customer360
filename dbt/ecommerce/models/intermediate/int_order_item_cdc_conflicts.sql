
{{ config(
    materialized='view',
    schema='staging',
    alias='int_order_item_cdc_conflicts'
) }}

WITH distinct_events AS (

    SELECT DISTINCT
        _BATCH_ID AS cdc_event_id,
        RAW_PAYLOAD AS raw_payload

    FROM {{ source('bronze', 'raw_cdc_order_items') }}

    WHERE _BATCH_ID IS NOT NULL

),

conflicting_events AS (

    SELECT
        cdc_event_id,
        COUNT(*) AS distinct_payload_count

    FROM distinct_events

    GROUP BY cdc_event_id

    HAVING COUNT(*) > 1

)

SELECT *
FROM conflicting_events
