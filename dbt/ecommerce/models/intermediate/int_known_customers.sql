{{ config(
    materialized='view',
    schema='staging',
    alias='int_known_customers'
) }}

SELECT DISTINCT
    customer_id

FROM {{ ref('int_customer_cdc_history') }}

WHERE is_deleted = FALSE
  AND customer_id IS NOT NULL
  AND customer_id > 0
