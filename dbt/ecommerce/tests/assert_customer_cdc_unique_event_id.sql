SELECT
    cdc_event_id,
    COUNT(*) AS record_count

FROM {{ ref('int_customer_cdc_history') }}

GROUP BY cdc_event_id

HAVING COUNT(*) > 1
    OR cdc_event_id IS NULL
