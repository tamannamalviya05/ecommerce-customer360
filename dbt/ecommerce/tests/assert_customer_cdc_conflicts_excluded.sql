SELECT
    h.cdc_event_id,
    h.customer_id

FROM {{ ref('int_customer_cdc_history') }} h

INNER JOIN {{ ref('int_customer_cdc_conflicts') }} c
    ON h.cdc_event_id = c.cdc_event_id
