
{{ config(
    materialized='view',
    schema='staging',
    alias='int_effective_clickstream'
) }}

WITH original_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID

    FROM {{ source('bronze', 'raw_clickstream') }}

),

replayed_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID,
        SOURCE_RECORD_ID,
        SOURCE_BATCH_ID,
        REPLAY_ID

    FROM {{ source('bronze', 'replayed_records') }}

    WHERE SOURCE_TABLE = 'RAW_CLICKSTREAM'
        AND SOURCE_RECORD_ID IS NOT NULL
        AND SOURCE_BATCH_ID IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY SOURCE_RECORD_ID, SOURCE_BATCH_ID
        ORDER BY
            _INGESTED_AT DESC NULLS LAST,
            REPLAY_ID DESC
    ) = 1

),

original_identities AS (

    SELECT
        RAW_PAYLOAD:event_id::STRING AS event_id,
        _BATCH_ID AS batch_id,
        COUNT(*) AS record_count

    FROM original_records

    GROUP BY 1, 2

),

eligible_replays AS (

    SELECT r.*

    FROM replayed_records r

    INNER JOIN original_identities o
        ON r.SOURCE_RECORD_ID = o.event_id
        AND r.SOURCE_BATCH_ID = o.batch_id

    WHERE o.record_count = 1
        AND r.RAW_PAYLOAD:event_id::STRING
            = r.SOURCE_RECORD_ID

),

unreplaced_originals AS (

    SELECT
        o.RAW_PAYLOAD,
        o._INGESTED_AT,
        o._SOURCE_SYSTEM,
        o._BATCH_ID

    FROM original_records o

    WHERE NOT EXISTS (

        SELECT 1

        FROM eligible_replays r

        WHERE r.SOURCE_RECORD_ID
            = o.RAW_PAYLOAD:event_id::STRING

            AND r.SOURCE_BATCH_ID = o._BATCH_ID

    )

),

matched_replays AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID

    FROM eligible_replays

)

SELECT * FROM unreplaced_originals

UNION ALL

SELECT * FROM matched_replays
