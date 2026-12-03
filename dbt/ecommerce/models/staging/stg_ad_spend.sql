{{ config(
    materialized='view',
    schema='staging',
    alias='stg_ad_spend'
) }}

WITH extracted AS (

    SELECT
        {{ extract_ad_spend_fields() }},

        _INGESTED_AT AS ingested_at,
        _SOURCE_SYSTEM AS source_system,
        _BATCH_ID AS batch_id

    FROM {{ ref('int_effective_ad_spend') }}

),

deduplicated AS (

    SELECT *
    FROM extracted

    WHERE spend_id IS NOT NULL
      AND spend_id <> ''

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY spend_id
        ORDER BY
            ingested_at DESC NULLS LAST,
            batch_id DESC NULLS LAST
    ) = 1

),

validated AS (

    SELECT
        *,
        {{ validate_ad_spend() }} AS validation_rule

    FROM deduplicated

),

valid_records AS (

    SELECT
        spend_id,
        campaign_id,
        campaign_name,
        channel,
        spend_date,

        spend_amount::NUMBER(18, 2) AS spend_amount,

        currency,

        impressions::NUMBER(38, 0) AS impressions,
        clicks::NUMBER(38, 0) AS clicks,
        conversions::NUMBER(38, 0) AS conversions,

        ingested_at,
        source_system,
        batch_id

    FROM validated

    WHERE validation_rule IS NULL

)

SELECT * FROM valid_records
