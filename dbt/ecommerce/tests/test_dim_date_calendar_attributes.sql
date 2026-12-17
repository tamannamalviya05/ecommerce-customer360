WITH known_dates AS (

    SELECT *
    FROM {{ ref('dim_date') }}
    WHERE is_unknown = FALSE

)

SELECT *
FROM known_dates

WHERE full_date IS NULL

    OR day_of_month IS DISTINCT FROM
        DAYOFMONTH(full_date)

    OR day_of_week IS DISTINCT FROM
        DAYOFWEEKISO(full_date)

    OR day_name IS DISTINCT FROM
        DECODE(
            DAYNAME(full_date),
            'Mon', 'Monday',
            'Tue', 'Tuesday',
            'Wed', 'Wednesday',
            'Thu', 'Thursday',
            'Fri', 'Friday',
            'Sat', 'Saturday',
            'Sun', 'Sunday'
        )

    OR day_of_year IS DISTINCT FROM
        DAYOFYEAR(full_date)

    OR week_of_year IS DISTINCT FROM
        WEEKISO(full_date)

    OR iso_week_year IS DISTINCT FROM
        YEAROFWEEKISO(full_date)

    OR month_number IS DISTINCT FROM
        MONTH(full_date)

    OR month_name IS DISTINCT FROM
        DECODE(
            MONTHNAME(full_date),
            'Jan', 'January',
            'Feb', 'February',
            'Mar', 'March',
            'Apr', 'April',
            'May', 'May',
            'Jun', 'June',
            'Jul', 'July',
            'Aug', 'August',
            'Sep', 'September',
            'Oct', 'October',
            'Nov', 'November',
            'Dec', 'December'
        )

    OR quarter_number IS DISTINCT FROM
        CEIL(MONTH(full_date) / 3.0)

    OR year_number IS DISTINCT FROM
        YEAR(full_date)

    OR is_weekend IS DISTINCT FROM
        (DAYOFWEEKISO(full_date) IN (6, 7))

    OR is_month_start IS DISTINCT FROM
        (full_date = DATE_TRUNC('MONTH', full_date)::DATE)

    OR is_month_end IS DISTINCT FROM
        (
            DATEADD(DAY, 1, full_date)
            = DATEADD(
                MONTH,
                1,
                DATE_TRUNC('MONTH', full_date)
            )
        )