{{ config(
    materialized='table',
    schema='silver',
    alias='dim_channel'
) }}

WITH channel_reference AS (

    SELECT
        channel_code::VARCHAR AS channel_code,
        channel_name::VARCHAR AS channel_name,
        platform::VARCHAR AS platform,
        channel_type::VARCHAR AS channel_type,
        is_paid::BOOLEAN AS is_paid

    FROM {{ ref('channel_mapping') }}

),

known_members AS (

    SELECT
        {{ generate_surrogate_key(
            'DIM_CHANNEL',
            ['channel_code']
        ) }} AS channel_key,

        channel_code,
        channel_name,
        platform,
        channel_type,
        is_paid,

        'REFERENCE_SEED'::VARCHAR AS source_system

    FROM channel_reference

),

unknown_member AS (

    SELECT
        -1::NUMBER(38,0) AS channel_key,
        'unknown'::VARCHAR AS channel_code,
        'Unknown'::VARCHAR AS channel_name,
        'Unknown'::VARCHAR AS platform,
        'Unknown'::VARCHAR AS channel_type,
        NULL::BOOLEAN AS is_paid,
        'SYSTEM_GENERATED'::VARCHAR AS source_system

)

SELECT *
FROM known_members

UNION ALL

SELECT *
FROM unknown_member
