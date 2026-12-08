{{ config(
    materialized='view',
    schema='staging',
    alias='int_known_orders'
) }}

SELECT DISTINCT
    order_id

FROM {{ ref('int_order_cdc_history') }}

WHERE is_deleted = FALSE
    AND order_id IS NOT NULL
    AND order_id > 0
