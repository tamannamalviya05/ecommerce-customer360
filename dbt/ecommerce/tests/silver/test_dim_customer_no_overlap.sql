
WITH customer_versions AS (

    SELECT
        customer_id,
        customer_key,
        valid_from,
        valid_to,

        LEAD(valid_from) OVER (
            PARTITION BY customer_id
            ORDER BY valid_from, customer_key
        ) AS next_valid_from

    FROM {{ ref('dim_customer') }}

    WHERE is_unknown = FALSE

)

SELECT *

FROM customer_versions

WHERE next_valid_from IS NOT NULL

AND (
       valid_to IS NULL
    OR valid_to > next_valid_from
)
