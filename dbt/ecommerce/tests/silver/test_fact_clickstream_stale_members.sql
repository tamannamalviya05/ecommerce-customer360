
WITH expected_events AS (

    SELECT DISTINCT
        event_id

    FROM {{ ref('stg_clickstream') }}

),

existing_events AS (

    SELECT
        event_id

    FROM {{ ref('fact_clickstream') }}

)

SELECT
    f.event_id

FROM existing_events f

LEFT JOIN expected_events e
    ON f.event_id = e.event_id

WHERE e.event_id IS NULL
