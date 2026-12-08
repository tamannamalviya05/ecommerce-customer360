{% macro validate_vendor_catalog() %}

    CASE

        WHEN NULLIF(TRIM(product_id), '') IS NULL
            THEN 'MISSING_PRODUCT_ID'

        WHEN NULLIF(TRIM(product_name), '') IS NULL
            THEN 'MISSING_PRODUCT_NAME'

        WHEN NULLIF(TRIM(sku), '') IS NULL
            THEN 'MISSING_SKU'

        WHEN NULLIF(TRIM(vendor_id), '') IS NULL
            THEN 'MISSING_VENDOR_ID'

        WHEN list_price IS NULL
            OR list_price <= 0
            THEN 'INVALID_LIST_PRICE'

        WHEN TRY_TO_DECIMAL(
            list_price::STRING, 18, 2
        ) IS NULL
            THEN 'LIST_PRICE_OUT_OF_RANGE'

        WHEN TRY_TO_DECIMAL(
            list_price::STRING, 18, 2
        ) <= 0
            THEN 'INVALID_LIST_PRICE'

        WHEN stock_quantity IS NULL
            OR stock_quantity < 0
            OR stock_quantity <> FLOOR(stock_quantity)
            THEN 'INVALID_STOCK_QUANTITY'

        WHEN currency IS NULL
            OR UPPER(TRIM(currency))
                NOT IN ('INR', 'USD', 'EUR', 'GBP')
            THEN 'INVALID_CURRENCY'

        WHEN NULLIF(TRIM(brand), '') IS NULL
            THEN 'MISSING_BRAND'

        WHEN NULLIF(TRIM(category), '') IS NULL
            THEN 'MISSING_CATEGORY'

        WHEN updated_at IS NULL
            THEN 'INVALID_UPDATED_AT'

        ELSE NULL

    END

{% endmacro %}
