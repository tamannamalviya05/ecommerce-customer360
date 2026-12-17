WITH unknown_members AS (

    SELECT *
    FROM {{ ref('dim_channel') }}

    WHERE channel_key = -1
       OR channel_code = 'unknown'

),

validation AS (

    SELECT
        COUNT(*) AS unknown_count,

        COUNT(
            CASE
                WHEN channel_key = -1
                    AND channel_code = 'unknown'
                    AND channel_name = 'Unknown'
                    AND platform = 'Unknown'
                    AND channel_type = 'Unknown'
                    AND is_paid IS NULL
                    AND source_system = 'SYSTEM_GENERATED'
                THEN 1
            END
        ) AS valid_unknown_count

    FROM unknown_members

)

SELECT *
FROM validation

WHERE unknown_count <> 1
   OR valid_unknown_count <> 1
