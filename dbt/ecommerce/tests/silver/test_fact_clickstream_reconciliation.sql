WITH source_counts AS (

    SELECT
        event_type,
        COUNT(*) AS total_events

    FROM {{ ref('stg_clickstream') }}

    GROUP BY event_type

),

fact_counts AS (

    SELECT
        event_type,
        COUNT(*) AS total_events

    FROM {{ ref('fact_clickstream') }}

    GROUP BY event_type

)

SELECT
    s.event_type AS source_event_type,
    f.event_type AS fact_event_type,
    s.total_events AS source_events,
    f.total_events AS fact_events

FROM source_counts s

FULL OUTER JOIN fact_counts f
    ON s.event_type = f.event_type

WHERE s.total_events IS DISTINCT FROM f.total_events
