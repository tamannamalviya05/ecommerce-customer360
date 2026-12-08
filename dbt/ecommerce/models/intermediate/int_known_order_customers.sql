{{ config(
    materialized='view',
    schema='staging',
    alias='int_known_order_customers'
) }}

SELECT DISTINCT
    order_id::NUMBER(38, 0) AS order_id,
    customer_id::NUMBER(38, 0) AS customer_id

FROM {{ ref('int_order_cdc_history') }}

WHERE is_deleted = FALSE
  AND order_id IS NOT NULL
  AND order_id > 0
  AND customer_id IS NOT NULL
  AND customer_id > 0
