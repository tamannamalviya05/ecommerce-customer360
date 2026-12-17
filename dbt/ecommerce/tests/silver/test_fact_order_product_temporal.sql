WITH product_versions AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY valid_from, product_key
        ) AS version_number

    FROM {{ ref('dim_product') }}

    WHERE is_unknown = FALSE

)

SELECT f.order_item_id

FROM {{ ref('fact_order') }} f

INNER JOIN product_versions p
    ON f.product_key = p.product_key

WHERE f.product_key <> -1

AND (
    f.product_id <> p.product_id
    OR p.is_deleted
    OR NOT COALESCE(
        (
            f.product_mapping_status = 'OBSERVED_TEMPORAL_MATCH'
            AND f.is_product_history_inferred = FALSE
            AND f.order_created_at >= p.valid_from
            AND (
                f.order_created_at < p.valid_to
                OR p.valid_to IS NULL
            )
        )
        OR
        (
            f.product_mapping_status = 'INFERRED_INITIAL_VERSION'
            AND f.is_product_history_inferred = TRUE
            AND p.version_number = 1
            AND f.order_created_at < p.valid_from
        ),
        FALSE
    )
)
