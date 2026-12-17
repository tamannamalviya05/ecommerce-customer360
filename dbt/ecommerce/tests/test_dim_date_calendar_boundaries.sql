WITH expected_dates AS (

    SELECT
        column1::DATE AS full_date,
        column2::NUMBER(38,0) AS date_key,
        column3::NUMBER(1,0) AS day_of_week,
        column4::VARCHAR AS day_name,
        column5::NUMBER(3,0) AS day_of_year,
        column6::NUMBER(2,0) AS week_of_year,
        column7::NUMBER(4,0) AS iso_week_year,
        column8::BOOLEAN AS is_weekend,
        column9::BOOLEAN AS is_month_start,
        column10::BOOLEAN AS is_month_end

    FROM VALUES
        ('2024-01-01', 20240101, 1, 'Monday',
            1, 1, 2024, FALSE, TRUE, FALSE),

        ('2024-02-29', 20240229, 4, 'Thursday',
            60, 9, 2024, FALSE, FALSE, TRUE),

        ('2024-03-01', 20240301, 5, 'Friday',
            61, 9, 2024, FALSE, TRUE, FALSE),

        ('2024-12-29', 20241229, 7, 'Sunday',
            364, 52, 2024, TRUE, FALSE, FALSE),

        ('2024-12-30', 20241230, 1, 'Monday',
            365, 1, 2025, FALSE, FALSE, FALSE),

        ('2024-12-31', 20241231, 2, 'Tuesday',
            366, 1, 2025, FALSE, FALSE, TRUE),

        ('2025-02-28', 20250228, 5, 'Friday',
            59, 9, 2025, FALSE, FALSE, TRUE),

        ('2026-01-03', 20260103, 6, 'Saturday',
            3, 1, 2026, TRUE, FALSE, FALSE),

        ('2026-12-31', 20261231, 4, 'Thursday',
            365, 53, 2026, FALSE, FALSE, TRUE),

        ('2027-01-01', 20270101, 5, 'Friday',
            1, 53, 2026, FALSE, TRUE, FALSE),

        ('2028-02-29', 20280229, 2, 'Tuesday',
            60, 9, 2028, FALSE, FALSE, TRUE),

        ('2030-12-31', 20301231, 2, 'Tuesday',
            365, 1, 2031, FALSE, FALSE, TRUE)

),

actual_dates AS (

    SELECT *
    FROM {{ ref('dim_date') }}
    WHERE is_unknown = FALSE

)

SELECT
    e.full_date,
    e.date_key AS expected_date_key,
    a.date_key AS actual_date_key,
    e.week_of_year AS expected_week,
    a.week_of_year AS actual_week,
    e.iso_week_year AS expected_iso_year,
    a.iso_week_year AS actual_iso_year

FROM expected_dates AS e

LEFT JOIN actual_dates AS a
    ON e.full_date = a.full_date

WHERE a.date_key IS NULL
    OR a.date_key IS DISTINCT FROM e.date_key
    OR a.day_of_week IS DISTINCT FROM e.day_of_week
    OR a.day_name IS DISTINCT FROM e.day_name
    OR a.day_of_year IS DISTINCT FROM e.day_of_year
    OR a.week_of_year IS DISTINCT FROM e.week_of_year
    OR a.iso_week_year IS DISTINCT FROM e.iso_week_year
    OR a.is_weekend IS DISTINCT FROM e.is_weekend
    OR a.is_month_start IS DISTINCT FROM e.is_month_start
    OR a.is_month_end IS DISTINCT FROM e.is_month_end