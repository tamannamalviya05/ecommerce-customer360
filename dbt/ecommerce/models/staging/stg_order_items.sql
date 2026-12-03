{{ config(
    materialized='view',
    schema='staging',
    alias='stg_order_items'
) }}

WITH latest_order_items AS (

    SELECT *

    FROM {{ ref('int_order_item_cdc_history') }}

    QUALIFY ROW_NUMBER() OVER (

        PARTITION BY order_item_id

        ORDER BY
            kafka_offset DESC NULLS LAST,
            source_ts_ns DESC NULLS LAST,
            source_file DESC NULLS LAST,
            source_position DESC NULLS LAST,
            source_row DESC NULLS LAST,
            event_ts_ms DESC NULLS LAST,
            ingested_at DESC,
            batch_id DESC

    ) = 1

)

SELECT
    l.order_item_id,

    l.order_id::NUMBER(38, 0) AS order_id,

    l.product_id::NUMBER(38, 0) AS product_id,

    l.quantity::NUMBER(38, 0) AS quantity,

    l.unit_price,
    l.discount_amount,
    l.tax_amount,
    l.shipping_amount,
    l.line_total,
    l.created_at,
    l.updated_at,
    l.cdc_operation,
    l.ingested_at

FROM latest_order_items l

LEFT JOIN {{ ref('int_order_item_cdc_blocked') }} b
    ON l.order_item_id = b.order_item_id

WHERE l.is_deleted = FALSE
  AND b.order_item_id IS NULL
