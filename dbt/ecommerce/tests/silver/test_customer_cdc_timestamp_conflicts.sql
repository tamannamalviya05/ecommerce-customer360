
SELECT
    customer_id,
    source_ts_ns,

    COUNT(
        DISTINCT SHA2(
            TO_JSON(
                ARRAY_CONSTRUCT(
                    first_name,
                    last_name,
                    LOWER(TRIM(email)),
                    city,
                    country,
                    is_deleted
                )
            ),
            256
        )
    ) AS distinct_states

FROM {{ ref('int_customer_cdc_history') }}

GROUP BY
    customer_id,
    source_ts_ns

HAVING distinct_states > 1
