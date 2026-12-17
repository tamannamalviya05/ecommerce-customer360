WITH versions AS (
    SELECT
        product_id,
        product_key,
        valid_from,
        valid_to,
        LEAD(valid_from) OVER (
            PARTITION BY product_id
            ORDER BY valid_from
        ) AS next_valid_from
    FROM {{ ref('dim_product') }}
    WHERE is_unknown = FALSE
)

SELECT *
FROM versions
WHERE next_valid_from IS NOT NULL
  AND (
      valid_to IS NULL
      OR valid_to > next_valid_from
  )
