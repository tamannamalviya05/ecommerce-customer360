{% macro validate_order_item() %}

    CASE

        WHEN cdc_operation IS NULL
            OR cdc_operation NOT IN ('c', 'u', 'r', 'd')
            THEN 'INVALID_CDC_OPERATION'

        WHEN order_item_id IS NULL
            OR order_item_id <= 0
            OR order_item_id <> TRUNC(order_item_id)
            THEN 'INVALID_ORDER_ITEM_ID'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                order_id IS NULL
                OR order_id <= 0
                OR order_id <> TRUNC(order_id)
            )
            THEN 'INVALID_ORDER_ID'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                product_id IS NULL
                OR product_id <= 0
                OR product_id <> TRUNC(product_id)
            )
            THEN 'INVALID_PRODUCT_ID'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                quantity IS NULL
                OR quantity <= 0
                OR quantity <> TRUNC(quantity)
            )
            THEN 'INVALID_QUANTITY'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                unit_price IS NULL
                OR unit_price < 0
            )
            THEN 'INVALID_UNIT_PRICE'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                discount_amount IS NULL
                OR discount_amount < 0
            )
            THEN 'INVALID_DISCOUNT_AMOUNT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                tax_amount IS NULL
                OR tax_amount < 0
            )
            THEN 'INVALID_TAX_AMOUNT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                shipping_amount IS NULL
                OR shipping_amount < 0
            )
            THEN 'INVALID_SHIPPING_AMOUNT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                line_total IS NULL
                OR line_total < 0
            )
            THEN 'INVALID_LINE_TOTAL'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND created_at IS NULL
            THEN 'INVALID_CREATED_AT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND updated_at IS NULL
            THEN 'INVALID_UPDATED_AT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND updated_at < created_at
            THEN 'INVALID_TIMESTAMP_SEQUENCE'

        WHEN cdc_operation IN ('c', 'u', 'r')
           AND known_order_id IS NULL
           THEN 'ORDER_NOT_FOUND'

        WHEN cdc_operation IN ('c', 'u', 'r')
           AND known_product_id IS NULL
           THEN 'PRODUCT_NOT_FOUND'

        ELSE NULL


    END

{% endmacro %}
