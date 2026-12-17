
{{ config(
    materialized='table',
    schema='silver',
    alias='dim_promotion'
) }}

WITH source_campaigns AS (

    SELECT
        TRIM(campaign_id::VARCHAR) AS campaign_id,
        TRIM(campaign_name) AS campaign_name,
        LOWER(TRIM(channel)) AS channel,
        spend_date::DATE AS spend_date

    FROM {{ ref('stg_ad_spend') }}

    WHERE campaign_id IS NOT NULL
      AND TRIM(campaign_id::VARCHAR) <> ''

),

campaign_dates AS (

    SELECT
        campaign_id,
        MIN(spend_date) AS observed_start_date,
        MAX(spend_date) AS observed_end_date

    FROM source_campaigns

    GROUP BY campaign_id

),

latest_campaign AS (

    SELECT
        campaign_id,
        campaign_name,
        channel

    FROM source_campaigns

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY campaign_id
        ORDER BY
            spend_date DESC,
            campaign_name DESC,
            channel DESC
    ) = 1

),

known_members AS (

    SELECT
        {{ generate_surrogate_key(
            'DIM_PROMOTION',
            ['c.campaign_id']
        ) }} AS promotion_key,

        c.campaign_id AS promotion_id,
        c.campaign_id,
        c.campaign_name AS promotion_name,
        'AD_CAMPAIGN'::VARCHAR AS promotion_type,
        'Unknown'::VARCHAR AS discount_type,
        c.channel,

        d.observed_start_date AS valid_from,
        NULL::DATE AS valid_to,
        d.observed_end_date,

        FALSE::BOOLEAN AS is_unknown

    FROM latest_campaign c

    INNER JOIN campaign_dates d
        ON c.campaign_id = d.campaign_id

),

unknown_member AS (

    SELECT
        -1::NUMBER(38,0) AS promotion_key,
        '-1'::VARCHAR AS promotion_id,
        NULL::VARCHAR AS campaign_id,
        'Unknown'::VARCHAR AS promotion_name,
        'Unknown'::VARCHAR AS promotion_type,
        'Unknown'::VARCHAR AS discount_type,
        'Unknown'::VARCHAR AS channel,
        '1900-01-01'::DATE AS valid_from,
        NULL::DATE AS valid_to,
        NULL::DATE AS observed_end_date,
        TRUE::BOOLEAN AS is_unknown

)

SELECT * FROM known_members

UNION ALL

SELECT * FROM unknown_member
