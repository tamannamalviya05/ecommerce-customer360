SELECT
    product_id,
    batch_id,
    COUNT(*) AS record_count

FROM {{ ref('stg_vendor_catalog') }}

GROUP BY
    product_id,
    batch_id

HAVING COUNT(*) > 1
