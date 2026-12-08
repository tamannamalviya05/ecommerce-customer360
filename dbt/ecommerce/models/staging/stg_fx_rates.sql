{{ config(
    materialized='view',
    schema='staging',
    alias='stg_fx_rates'
) }}

WITH extracted AS (

    SELECT
        {{ extract_fx_rate_fields() }},

        _INGESTED_AT AS ingested_at,
        _SOURCE_SYSTEM AS source_system,
        _BATCH_ID AS batch_id,
        _REPLAY_BATCH_ID AS replay_batch_id

    FROM {{ ref('int_effective_fx_rates') }}

),

validated AS (

    SELECT
        *,
        {{ validate_fx_rate() }} AS validation_rule

    FROM extracted

),

valid_records AS (

    SELECT *

    FROM validated

    WHERE validation_rule IS NULL

),

deduplicated AS (

    SELECT *

    FROM valid_records

    QUALIFY ROW_NUMBER() OVER (

        PARTITION BY
            base_currency,
            quote_currency,
            rate_date

        ORDER BY
            ingested_at DESC NULLS LAST,
            batch_id DESC NULLS LAST,
            exchange_rate DESC NULLS LAST,
            source_system DESC NULLS LAST,
            replay_batch_id DESC NULLS LAST

    ) = 1

)

SELECT
    base_currency,
    quote_currency,
    exchange_rate,
    rate_date,
    ingested_at,
    source_system,
    batch_id,

    CONCAT(
        base_currency, '|',
        quote_currency, '|',
        TO_VARCHAR(rate_date, 'YYYY-MM-DD')
    ) AS fx_rate_key,

    replay_batch_id

FROM deduplicated
