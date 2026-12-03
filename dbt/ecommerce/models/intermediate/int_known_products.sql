{{ config(
    materialized='view',
    schema='staging',
    alias='int_known_products'
) }}

WITH normalized AS (

    SELECT
        TRIM(product_id) AS raw_product_id

    FROM {{ ref('stg_vendor_catalog') }}

),

typed AS (

    SELECT
        TRY_TO_NUMBER(raw_product_id, 38, 0) AS product_id

    FROM normalized

    WHERE REGEXP_LIKE(raw_product_id, '^[0-9]+$')

)

SELECT DISTINCT
    product_id

FROM typed

WHERE product_id IS NOT NULL
    AND product_id > 0
