{{ config(
    materialized='table',
    schema='silver',
    alias='dim_date'
) }}

WITH date_spine AS (

    SELECT
        DATEADD(
            DAY,
            ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1,
            '2024-01-01'::DATE
        )::DATE AS full_date

    FROM TABLE(GENERATOR(ROWCOUNT => 2557))

),

calendar_attributes AS (

    SELECT
        TO_NUMBER(
            TO_CHAR(full_date, 'YYYYMMDD')
        )::NUMBER(38,0) AS date_key,

        full_date,

        DAYOFMONTH(full_date)::NUMBER(2,0)
            AS day_of_month,

        DAYOFWEEKISO(full_date)::NUMBER(1,0)
            AS day_of_week,

        CASE DAYOFWEEKISO(full_date)
            WHEN 1 THEN 'Monday'
            WHEN 2 THEN 'Tuesday'
            WHEN 3 THEN 'Wednesday'
            WHEN 4 THEN 'Thursday'
            WHEN 5 THEN 'Friday'
            WHEN 6 THEN 'Saturday'
            WHEN 7 THEN 'Sunday'
        END::VARCHAR AS day_name,

        DAYOFYEAR(full_date)::NUMBER(3,0)
            AS day_of_year,

        WEEKISO(full_date)::NUMBER(2,0)
            AS week_of_year,

        YEAROFWEEKISO(full_date)::NUMBER(4,0)
            AS iso_week_year,

        MONTH(full_date)::NUMBER(2,0)
            AS month_number,

        CASE MONTH(full_date)
            WHEN 1 THEN 'January'
            WHEN 2 THEN 'February'
            WHEN 3 THEN 'March'
            WHEN 4 THEN 'April'
            WHEN 5 THEN 'May'
            WHEN 6 THEN 'June'
            WHEN 7 THEN 'July'
            WHEN 8 THEN 'August'
            WHEN 9 THEN 'September'
            WHEN 10 THEN 'October'
            WHEN 11 THEN 'November'
            WHEN 12 THEN 'December'
        END::VARCHAR AS month_name,

        QUARTER(full_date)::NUMBER(1,0)
            AS quarter_number,

        YEAR(full_date)::NUMBER(4,0)
            AS year_number,

        (DAYOFWEEKISO(full_date) IN (6, 7))
            AS is_weekend,

        (DAYOFMONTH(full_date) = 1)
            AS is_month_start,

        (full_date = LAST_DAY(full_date, 'MONTH'))
            AS is_month_end,

        FALSE::BOOLEAN AS is_unknown

    FROM date_spine

),

unknown_member AS (

    SELECT
        -1::NUMBER(38,0) AS date_key,
        NULL::DATE AS full_date,
        NULL::NUMBER(2,0) AS day_of_month,
        NULL::NUMBER(1,0) AS day_of_week,
        'Unknown'::VARCHAR AS day_name,
        NULL::NUMBER(3,0) AS day_of_year,
        NULL::NUMBER(2,0) AS week_of_year,
        NULL::NUMBER(4,0) AS iso_week_year,
        NULL::NUMBER(2,0) AS month_number,
        'Unknown'::VARCHAR AS month_name,
        NULL::NUMBER(1,0) AS quarter_number,
        NULL::NUMBER(4,0) AS year_number,
        NULL::BOOLEAN AS is_weekend,
        NULL::BOOLEAN AS is_month_start,
        NULL::BOOLEAN AS is_month_end,
        TRUE::BOOLEAN AS is_unknown

)

SELECT *
FROM calendar_attributes

UNION ALL

SELECT *
FROM unknown_member