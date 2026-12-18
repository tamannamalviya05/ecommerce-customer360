SELECT
    *

FROM {{ ref('gold_conversion_rate') }}

WHERE total_sessions <= 0

    OR converted_sessions < 0

    OR non_converted_sessions < 0

    OR converted_sessions > total_sessions

    OR non_converted_sessions > total_sessions

    OR converted_sessions + non_converted_sessions
        <> total_sessions

    OR conversion_rate_pct < 0

    OR conversion_rate_pct > 100

    OR conversion_rate_pct IS DISTINCT FROM
        ROUND(
            converted_sessions * 100.0
            / NULLIF(total_sessions, 0),
            2
        )
