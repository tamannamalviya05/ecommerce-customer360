SELECT
    product_id,
    batch_id,
    list_price,
    stock_quantity

FROM {{ ref('stg_vendor_catalog') }}

WHERE list_price IS NULL
   OR list_price <= 0
   OR stock_quantity IS NULL
   OR stock_quantity < 0
   OR stock_quantity <> FLOOR(stock_quantity)
