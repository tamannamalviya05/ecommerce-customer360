WITH validation AS (

    SELECT
        COALESCE(
            COUNT_IF(date_key = -1),
            0
        ) AS reserved_key_count,

        COALESCE(
            COUNT_IF(is_unknown = TRUE),
            0
        ) AS unknown_member_count,

        COALESCE(
            COUNT_IF(
                date_key = -1
                AND (
                    is_unknown IS DISTINCT FROM TRUE
                    OR full_date IS NOT NULL
                    OR day_of_month IS NOT NULL
                    OR day_of_week IS NOT NULL
                    OR day_name IS DISTINCT FROM 'Unknown'
                    OR day_of_year IS NOT NULL
                    OR week_of_year IS NOT NULL
                    OR iso_week_year IS NOT NULL
                    OR month_number IS NOT NULL
                    OR month_name IS DISTINCT FROM 'Unknown'
                    OR quarter_number IS NOT NULL
                    OR year_number IS NOT NULL
                    OR is_weekend IS NOT NULL
                    OR is_month_start IS NOT NULL
                    OR is_month_end IS NOT NULL
                )
            ),
            0
        ) AS invalid_unknown_members,

        COALESCE(
            COUNT_IF(
                date_key IS NULL
                OR is_unknown IS NULL
                OR (
                    date_key <> -1
                    AND is_unknown = TRUE
                )
                OR (
                    date_key <= 0
                    AND date_key <> -1
                )
            ),
            0
        ) AS invalid_key_assignments

    FROM {{ ref('dim_date') }}

)

SELECT *
FROM validation

WHERE reserved_key_count <> 1
    OR unknown_member_count <> 1
    OR invalid_unknown_members <> 0
    OR invalid_key_assignments <> 0