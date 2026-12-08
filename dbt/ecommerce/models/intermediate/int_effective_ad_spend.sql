{{ config(
    materialized='view',
    schema='staging',
    alias='int_effective_ad_spend'
) }}

WITH original_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID

    FROM {{ source('bronze', 'raw_ad_spend') }}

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

    WHERE SOURCE_TABLE = 'RAW_AD_SPEND'
      AND SOURCE_RECORD_ID IS NOT NULL
      AND SOURCE_BATCH_ID IS NOT NULL

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY SOURCE_RECORD_ID, SOURCE_BATCH_ID
        ORDER BY
            _INGESTED_AT DESC NULLS LAST,
            REPLAY_ID DESC
    ) = 1

),

unchanged_original_records AS (

    SELECT
        original.RAW_PAYLOAD,
        original._INGESTED_AT,
        original._SOURCE_SYSTEM,
        original._BATCH_ID

    FROM original_records AS original

    WHERE NOT EXISTS (

        SELECT 1

        FROM replayed_records AS replay

        WHERE replay.SOURCE_RECORD_ID =
            original.RAW_PAYLOAD:spend_id::STRING

          AND replay.SOURCE_BATCH_ID =
            original._BATCH_ID

    )

),

matched_replayed_records AS (

    SELECT
        replay.RAW_PAYLOAD,
        replay._INGESTED_AT,
        replay._SOURCE_SYSTEM,
        replay._BATCH_ID

    FROM replayed_records AS replay

    WHERE EXISTS (

        SELECT 1

        FROM original_records AS original

        WHERE replay.SOURCE_RECORD_ID =
            original.RAW_PAYLOAD:spend_id::STRING

          AND replay.SOURCE_BATCH_ID =
            original._BATCH_ID

    )

)

SELECT * FROM unchanged_original_records

UNION ALL

SELECT * FROM matched_replayed_records
