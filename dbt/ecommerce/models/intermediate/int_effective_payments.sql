{{ config(
    materialized='view',
    schema='staging',
    alias='int_effective_payments'
) }}

WITH original_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID

    FROM {{ source('bronze', 'raw_payments') }}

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

    WHERE SOURCE_TABLE = 'RAW_PAYMENTS'
      AND SOURCE_RECORD_ID IS NOT NULL
      AND SOURCE_BATCH_ID IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            SOURCE_RECORD_ID,
            SOURCE_BATCH_ID
        ORDER BY
            _INGESTED_AT DESC NULLS LAST,
            REPLAY_ID DESC
    ) = 1

),

unreplaced_originals AS (

    SELECT
        original.RAW_PAYLOAD,
        original._INGESTED_AT,
        original._SOURCE_SYSTEM,
        original._BATCH_ID

    FROM original_records original

    WHERE NOT EXISTS (

        SELECT 1

        FROM replayed_records replayed

        WHERE replayed.SOURCE_RECORD_ID =
            original.RAW_PAYLOAD:payment_id::STRING

          AND replayed.SOURCE_BATCH_ID =
            original._BATCH_ID

    )

),

matched_replays AS (

    SELECT
        replayed.RAW_PAYLOAD,
        replayed._INGESTED_AT,
        replayed._SOURCE_SYSTEM,
        replayed._BATCH_ID

    FROM replayed_records replayed

    WHERE EXISTS (

        SELECT 1

        FROM original_records original

        WHERE replayed.SOURCE_RECORD_ID =
            original.RAW_PAYLOAD:payment_id::STRING

          AND replayed.SOURCE_BATCH_ID =
            original._BATCH_ID

    )

)

SELECT * FROM unreplaced_originals

UNION ALL

SELECT * FROM matched_replays
