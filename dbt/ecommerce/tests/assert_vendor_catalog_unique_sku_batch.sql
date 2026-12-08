SELECT
    sku,
    batch_id,
    COUNT(*) AS record_count

FROM {{ ref('stg_vendor_catalog') }}

GROUP BY
    sku,
    batch_id

HAVING COUNT(*) > 1
