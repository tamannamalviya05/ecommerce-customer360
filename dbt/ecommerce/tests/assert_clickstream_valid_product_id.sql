
SELECT
    event_id,
    event_type,
    product_id

FROM {{ ref('stg_clickstream') }}

WHERE (
        event_type IN (
            'product_view',
            'add_to_cart',
            'remove_from_cart',
            'purchase'
        )
        AND product_id IS NULL
    )

    OR (
        product_id IS NOT NULL
        AND (
            product_id <= 0
            OR product_id <> TRUNC(product_id)
        )
    )
