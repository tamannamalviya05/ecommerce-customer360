WITH customer_versions AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY valid_from, customer_key
        ) AS version_number

    FROM {{ ref('dim_customer') }}

    WHERE is_unknown = FALSE

)

SELECT f.order_item_id

FROM {{ ref('fact_order') }} f

INNER JOIN customer_versions c
    ON f.customer_key = c.customer_key

WHERE f.customer_key <> -1

AND (
    f.customer_id <> c.customer_id
    OR c.is_deleted
    OR NOT COALESCE(
        (
            f.customer_mapping_status = 'OBSERVED_TEMPORAL_MATCH'
            AND f.is_customer_history_inferred = FALSE
            AND f.order_created_at >= c.valid_from
            AND (
                f.order_created_at < c.valid_to
                OR c.valid_to IS NULL
            )
        )
        OR
        (
            f.customer_mapping_status = 'INFERRED_INITIAL_VERSION'
            AND f.is_customer_history_inferred = TRUE
            AND c.version_number = 1
            AND f.order_created_at >= c.created_at
            AND f.order_created_at < c.valid_from
        ),
        FALSE
    )
)
