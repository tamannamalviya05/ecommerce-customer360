SELECT
    customer_id,
    kpi_date,
    total_carts,
    completed_carts,
    abandoned_carts,
    cart_abandonment_pct

FROM {{ ref('gold_cart_abandonment') }}

WHERE total_carts <= 0

    OR completed_carts < 0

    OR abandoned_carts < 0

    OR completed_carts > total_carts

    OR abandoned_carts > total_carts

    OR completed_carts + abandoned_carts <> total_carts

    OR cart_abandonment_pct < 0

    OR cart_abandonment_pct > 100

    OR cart_abandonment_pct <> ROUND(
        abandoned_carts * 100.0
        / NULLIF(total_carts, 0),
        2
    )
