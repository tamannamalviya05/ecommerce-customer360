
WITH expected_order_items AS (

    SELECT DISTINCT
        i.order_item_id

    FROM {{ ref('stg_order_items') }} i

    INNER JOIN {{ ref('stg_orders') }} o
        ON i.order_id = o.order_id

),

existing_order_items AS (

    SELECT
        order_item_id

    FROM {{ ref('fact_order') }}

)

SELECT
    f.order_item_id

FROM existing_order_items f

LEFT JOIN expected_order_items e
    ON f.order_item_id = e.order_item_id

WHERE e.order_item_id IS NULL
