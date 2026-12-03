{{ config(
    materialized='view',
    schema='staging',
    alias='int_effective_fx_rates'
) }}

WITH original_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID,

        {{ generate_fx_rate_source_id('RAW_PAYLOAD') }}
            AS source_record_id

    FROM {{ source('bronze', 'raw_fx_rates') }}

),

original_identities AS (

    SELECT
        source_record_id,
        _BATCH_ID,
        COUNT(*) AS identity_count

    FROM original_records

    GROUP BY
        source_record_id,
        _BATCH_ID

),

replayed_records AS (

    SELECT
        RAW_PAYLOAD,
        _INGESTED_AT,
        _SOURCE_SYSTEM,
        _BATCH_ID AS replay_batch_id,
        SOURCE_RECORD_ID,
        SOURCE_BATCH_ID,
        REPLAY_ID,
        CORRECTION_ID,
        QUARANTINE_KEY

    FROM {{ source('bronze', 'replayed_records') }}

    WHERE SOURCE_TABLE = 'RAW_FX_RATES'
      AND SOURCE_RECORD_ID IS NOT NULL
      AND SOURCE_BATCH_ID IS NOT NULL
      AND CORRECTION_ID IS NOT NULL
      AND QUARANTINE_KEY IS NOT NULL

),

unique_replays AS (

    SELECT *

    FROM replayed_records

    QUALIFY
        COUNT(*) OVER (
            PARTITION BY
                SOURCE_RECORD_ID,
                SOURCE_BATCH_ID
        ) = 1

        AND COUNT(*) OVER (
            PARTITION BY CORRECTION_ID
        ) = 1

),

authorized_replays AS (

    SELECT
        replay.*

    FROM unique_replays replay

    INNER JOIN original_identities identity

        ON replay.SOURCE_RECORD_ID =
            identity.source_record_id

        AND replay.SOURCE_BATCH_ID =
            identity._BATCH_ID

        AND identity.identity_count = 1

    INNER JOIN original_records original

        ON replay.SOURCE_RECORD_ID =
            original.source_record_id

        AND replay.SOURCE_BATCH_ID =
            original._BATCH_ID

    INNER JOIN
        {{ source('quarantine', 'quarantine_corrections') }}
        correction

        ON replay.CORRECTION_ID =
            correction.CORRECTION_ID

        AND replay.QUARANTINE_KEY =
            correction.QUARANTINE_KEY

        AND correction.SOURCE_TABLE = 'RAW_FX_RATES'

        AND replay.SOURCE_RECORD_ID =
            correction.SOURCE_RECORD_ID

        AND replay.SOURCE_BATCH_ID =
            correction.SOURCE_BATCH_ID

        AND original.RAW_PAYLOAD =
            correction.ORIGINAL_PAYLOAD

        AND replay.RAW_PAYLOAD =
            correction.CORRECTED_PAYLOAD

    INNER JOIN
        {{ source('quarantine', 'quarantined_records') }}
        quarantine

        ON correction.QUARANTINE_ID =
            quarantine.QUARANTINE_ID

        AND correction.QUARANTINE_KEY =
            quarantine.QUARANTINE_KEY

        AND correction.SOURCE_TABLE =
            quarantine.SOURCE_TABLE

        AND correction.SOURCE_RECORD_ID =
            quarantine.SOURCE_RECORD_ID

        AND correction.SOURCE_BATCH_ID =
            quarantine.SOURCE_BATCH_ID

        AND correction.ORIGINAL_PAYLOAD =
            quarantine.RAW_PAYLOAD

    WHERE replay._SOURCE_SYSTEM = 'quarantine_replay'

      AND replay.replay_batch_id =
          CONCAT('replay_', replay.CORRECTION_ID)

      AND (

          (
              correction.STATUS = 'CORRECTED'
              AND quarantine.STATUS = 'PENDING'
          )

          OR

          (
              correction.STATUS = 'RESOLVED'
              AND quarantine.STATUS = 'RESOLVED'
              AND correction.REPROCESS_BATCH_ID =
                  replay.replay_batch_id
          )

      )

    QUALIFY COUNT(*) OVER (
        PARTITION BY replay.CORRECTION_ID
    ) = 1

),

extracted_replays AS (

    SELECT
        *,
        {{ extract_fx_rate_fields() }}

    FROM authorized_replays

),

validated_replays AS (

    SELECT
        *,
        {{ validate_fx_rate() }} AS validation_rule

    FROM extracted_replays

),

valid_replays AS (

    SELECT
        *

    FROM validated_replays

    WHERE validation_rule IS NULL

),

extracted_originals AS (

    SELECT
        *,
        {{ extract_fx_rate_fields() }}

    FROM original_records

),

validated_originals AS (

    SELECT
        *,
        {{ validate_fx_rate() }} AS validation_rule

    FROM extracted_originals

),

eligible_replays AS (

    SELECT
        replay.*

    FROM valid_replays replay

    INNER JOIN validated_originals original

        ON replay.SOURCE_RECORD_ID =
            original.source_record_id

        AND replay.SOURCE_BATCH_ID =
            original._BATCH_ID

    WHERE original.validation_rule IS NOT NULL

      AND (

          original.base_currency IS NULL

          OR NOT REGEXP_LIKE(
              original.base_currency,
              '[A-Z]{3}'
          )

          OR original.base_currency =
              replay.base_currency

      )

      AND (

          original.quote_currency IS NULL

          OR NOT REGEXP_LIKE(
              original.quote_currency,
              '[A-Z]{3}'
          )

          OR original.quote_currency =
              replay.quote_currency

      )

      AND (

          original.rate_date IS NULL

          OR original.rate_date =
              replay.rate_date

      )

      AND NOT EXISTS (

          SELECT 1

          FROM validated_originals existing

          WHERE existing.validation_rule IS NULL

            AND existing.base_currency =
                replay.base_currency

            AND existing.quote_currency =
                replay.quote_currency

            AND existing.rate_date =
                replay.rate_date

      )

    QUALIFY COUNT(*) OVER (

        PARTITION BY
            replay.base_currency,
            replay.quote_currency,
            replay.rate_date

    ) = 1

),

unreplaced_originals AS (

    SELECT
        original.RAW_PAYLOAD,
        original._INGESTED_AT,
        original._SOURCE_SYSTEM,
        original._BATCH_ID,

        CAST(NULL AS VARCHAR) AS _REPLAY_BATCH_ID

    FROM original_records original

    WHERE NOT EXISTS (

        SELECT 1

        FROM eligible_replays replay

        WHERE replay.SOURCE_RECORD_ID =
            original.source_record_id

          AND replay.SOURCE_BATCH_ID =
            original._BATCH_ID

    )

),

matched_replays AS (

    SELECT
        replay.RAW_PAYLOAD,
        replay._INGESTED_AT,
        replay._SOURCE_SYSTEM,

        replay.SOURCE_BATCH_ID AS _BATCH_ID,

        replay.replay_batch_id AS _REPLAY_BATCH_ID

    FROM eligible_replays replay

)

SELECT * FROM unreplaced_originals

UNION ALL

SELECT * FROM matched_replays
