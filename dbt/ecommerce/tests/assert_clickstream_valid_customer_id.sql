
SELECT
    event_id,
    customer_id

FROM {{ ref('stg_clickstream') }}

WHERE customer_id IS NULL
    OR customer_id <= 0
    OR customer_id <> TRUNC(customer_id)
