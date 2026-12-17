WITH expected_items AS (

    SELECT i.order_item_id

    FROM {{ ref('stg_order_items') }} i

    INNER JOIN {{ ref('stg_orders') }} o
        ON i.order_id = o.order_id

),

actual_items AS (

    SELECT
        order_item_id,
        COUNT(*) AS row_count

    FROM {{ ref('fact_order') }}

    GROUP BY order_item_id

)

SELECT
    COALESCE(e.order_item_id, a.order_item_id) AS order_item_id

FROM expected_items e

FULL OUTER JOIN actual_items a
    ON e.order_item_id = a.order_item_id

WHERE e.order_item_id IS NULL
   OR a.order_item_id IS NULL
   OR a.row_count <> 1
