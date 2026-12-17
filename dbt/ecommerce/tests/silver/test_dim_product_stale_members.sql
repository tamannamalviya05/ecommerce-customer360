
WITH source_product_ids AS (

    SELECT DISTINCT
        product_id::NUMBER(38,0) AS product_id

    FROM {{ ref('stg_vendor_catalog') }}

    WHERE product_id > 0
      AND updated_at IS NOT NULL

),

dimension_product_ids AS (

    SELECT DISTINCT product_id

    FROM {{ ref('dim_product') }}

    WHERE NOT is_unknown

)

SELECT
    d.product_id

FROM dimension_product_ids d

LEFT JOIN source_product_ids s
    ON d.product_id = s.product_id

WHERE s.product_id IS NULL
