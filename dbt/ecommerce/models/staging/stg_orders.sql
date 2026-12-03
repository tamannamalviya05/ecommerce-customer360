{{ config(
    materialized='view',
    schema='staging',
    alias='stg_orders'
) }}

WITH order_history AS (

    SELECT *
    FROM {{ ref('int_order_cdc_history') }}

),

latest_order_state AS (

    SELECT *

    FROM order_history

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY
            kafka_offset DESC NULLS LAST,
            source_ts_ns DESC NULLS LAST,
            source_file DESC NULLS LAST,
            source_position DESC NULLS LAST,
            source_row DESC NULLS LAST,
            event_ts_ms DESC NULLS LAST,
            ingested_at DESC NULLS LAST,
            batch_id DESC NULLS LAST
    ) = 1

),

active_orders AS (

    SELECT
        order_id,
        customer_id::NUMBER(38, 0) AS customer_id,
        order_status,
        total_amount,
        created_at,
        updated_at,
        cdc_operation,
        ingested_at

    FROM latest_order_state l

    WHERE l.is_deleted = FALSE

      AND NOT EXISTS (

          SELECT 1

          FROM {{ ref('int_order_cdc_blocked') }} b

          WHERE b.order_id = l.order_id

      )

)

SELECT *
FROM active_orders
