
SELECT
    event_id,
    session_id,
    page_url

FROM {{ ref('stg_clickstream') }}

WHERE NULLIF(TRIM(event_id), '') IS NULL
    OR NULLIF(TRIM(session_id), '') IS NULL
    OR NULLIF(TRIM(page_url), '') IS NULL
