WITH seed_records AS (

    SELECT *
    FROM {{ ref('channel_mapping') }}

),

dimension_records AS (

    SELECT *
    FROM {{ ref('dim_channel') }}

    WHERE channel_code <> 'unknown'

)

SELECT
    s.channel_code AS seed_channel_code,
    d.channel_code AS dimension_channel_code,
    s.channel_name AS seed_channel_name,
    d.channel_name AS dimension_channel_name,
    s.platform AS seed_platform,
    d.platform AS dimension_platform,
    s.channel_type AS seed_channel_type,
    d.channel_type AS dimension_channel_type,
    s.is_paid AS seed_is_paid,
    d.is_paid AS dimension_is_paid,
    d.source_system

FROM seed_records s

FULL OUTER JOIN dimension_records d
    ON s.channel_code = d.channel_code

WHERE s.channel_code IS NULL
   OR d.channel_code IS NULL

   OR s.channel_name IS DISTINCT FROM d.channel_name

   OR s.platform IS DISTINCT FROM d.platform

   OR s.channel_type IS DISTINCT FROM d.channel_type

   OR s.is_paid IS DISTINCT FROM d.is_paid

   OR d.source_system IS DISTINCT FROM 'REFERENCE_SEED'
