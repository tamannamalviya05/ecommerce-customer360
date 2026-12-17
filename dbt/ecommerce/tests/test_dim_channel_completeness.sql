WITH validation AS (

    SELECT
        COUNT(*) AS total_records,

        COUNT(DISTINCT channel_code)
            AS distinct_channel_codes,

        COUNT(DISTINCT channel_key)
            AS distinct_channel_keys,

        COUNT(CASE WHEN channel_key > 0 THEN 1 END)
            AS known_members,

        COUNT(CASE WHEN channel_key = -1 THEN 1 END)
            AS unknown_members,

        COUNT(CASE WHEN is_paid = TRUE THEN 1 END)
            AS paid_channels,

        COUNT(CASE WHEN is_paid = FALSE THEN 1 END)
            AS unpaid_channels,

        COUNT(CASE WHEN is_paid IS NULL THEN 1 END)
            AS unknown_paid_status

    FROM {{ ref('dim_channel') }}

)

SELECT *
FROM validation

WHERE total_records <> 10
   OR distinct_channel_codes <> 10
   OR distinct_channel_keys <> 10
   OR known_members <> 9
   OR unknown_members <> 1
   OR paid_channels <> 4
   OR unpaid_channels <> 1
   OR unknown_paid_status <> 5
