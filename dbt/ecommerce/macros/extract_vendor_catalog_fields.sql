{% macro extract_vendor_catalog_fields() %}

    TRIM(RAW_PAYLOAD:product_id::STRING)
        AS product_id,

    TRIM(RAW_PAYLOAD:sku::STRING)
        AS sku,

    TRIM(RAW_PAYLOAD:product_name::STRING)
        AS product_name,

    TRIM(RAW_PAYLOAD:vendor_id::STRING)
        AS vendor_id,

    TRIM(RAW_PAYLOAD:brand::STRING)
        AS brand,

    TRIM(RAW_PAYLOAD:category::STRING)
        AS category,

    UPPER(TRIM(RAW_PAYLOAD:currency::STRING))
        AS currency,

    TRY_TO_DECIMAL(
        RAW_PAYLOAD:list_price::STRING,
        38, 12
    ) AS list_price,

    TRY_TO_DECIMAL(
        RAW_PAYLOAD:stock_quantity::STRING,
        38, 12
    ) AS stock_quantity,

    TRY_TO_TIMESTAMP_TZ(
        RAW_PAYLOAD:updated_at::STRING
    ) AS updated_at

{% endmacro %}
