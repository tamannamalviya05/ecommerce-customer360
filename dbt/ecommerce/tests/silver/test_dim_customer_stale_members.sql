
WITH effective_customers AS (

    SELECT DISTINCT customer_id

    FROM {{ ref('int_customer_cdc_history') }}

    WHERE customer_id IS NOT NULL
      AND customer_id > 0
      AND source_ts_ns IS NOT NULL
      AND batch_id IS NOT NULL
      AND cdc_operation IN ('c', 'u', 'r', 'd')

)

SELECT
    d.customer_id,
    d.customer_key

FROM {{ ref('dim_customer') }} d

LEFT JOIN effective_customers e
    ON d.customer_id = e.customer_id

WHERE d.is_unknown = FALSE
  AND e.customer_id IS NULL
