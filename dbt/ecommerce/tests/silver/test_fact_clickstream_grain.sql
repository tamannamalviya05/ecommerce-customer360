WITH expected AS (

    SELECT
        event_id,
        COUNT(*) AS expected_count

    FROM {{ ref('stg_clickstream') }}

    GROUP BY event_id

),

actual AS (

    SELECT
        event_id,
        COUNT(*) AS actual_count

    FROM {{ ref('fact_clickstream') }}

    GROUP BY event_id

)

SELECT
    COALESCE(e.event_id, a.event_id) AS event_id,
    e.expected_count,
    a.actual_count

FROM expected e

FULL OUTER JOIN actual a
    ON e.event_id = a.event_id

WHERE COALESCE(e.expected_count, 0) <> 1
   OR COALESCE(a.actual_count, 0) <> 1
