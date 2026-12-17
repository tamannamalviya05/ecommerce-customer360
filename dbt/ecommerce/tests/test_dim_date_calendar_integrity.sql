WITH known_dates AS (

    SELECT *
    FROM {{ ref('dim_date') }}
    WHERE is_unknown = FALSE

),

calendar_summary AS (

    SELECT
        COUNT(*) AS total_dates,

        COUNT(DISTINCT full_date)
            AS distinct_dates,

        MIN(full_date) AS earliest_date,

        MAX(full_date) AS latest_date,

        COALESCE(
            COUNT_IF(full_date IS NULL),
            0
        ) AS missing_dates,

        COALESCE(
            COUNT_IF(
                date_key IS NULL
                OR date_key <= 0
                OR date_key <> TO_NUMBER(
                    TO_CHAR(full_date, 'YYYYMMDD')
                )
            ),
            0
        ) AS invalid_date_keys

    FROM known_dates

)

SELECT *
FROM calendar_summary

WHERE total_dates <> 2557
    OR distinct_dates <> 2557
    OR earliest_date IS NULL
    OR earliest_date <> '2024-01-01'::DATE
    OR latest_date IS NULL
    OR latest_date <> '2030-12-31'::DATE
    OR missing_dates <> 0
    OR invalid_date_keys <> 0