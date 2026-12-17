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

SELECT f.event_id

FROM {{ ref('fact_clickstream') }} f

LEFT JOIN product_versions p
    ON f.product_key = p.product_key

WHERE (

    f.product_key <> -1

    AND (

        p.product_key IS NULL

        OR f.product_id IS DISTINCT FROM p.product_id

        OR p.is_deleted

        OR NOT COALESCE(

            (
                f.product_mapping_status =
                    'OBSERVED_TEMPORAL_MATCH'

                AND NOT f.is_product_history_inferred

                AND f.event_timestamp >= p.valid_from

                AND (
                    f.event_timestamp < p.valid_to
                    OR p.valid_to IS NULL
                )
            )

            OR

            (
                f.product_mapping_status =
                    'INFERRED_INITIAL_VERSION'

                AND f.is_product_history_inferred

                AND p.version_number = 1
                AND f.event_timestamp < p.valid_from
            ),

            FALSE
        )

    )

)

OR (

    f.product_id IS NULL

    AND (
        f.product_key <> -1
        OR f.product_mapping_status <> 'NOT_APPLICABLE'
        OR f.is_product_history_inferred
    )

)

OR (

    f.product_id IS NOT NULL

    AND f.product_key = -1

    AND (
        f.product_mapping_status <> 'UNKNOWN'
        OR f.is_product_history_inferred
    )

)
