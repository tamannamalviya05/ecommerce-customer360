{% macro validate_order() %}

    CASE

        WHEN cdc_operation IS NULL
            OR cdc_operation NOT IN ('c', 'u', 'r', 'd')
            THEN 'INVALID_CDC_OPERATION'

        WHEN order_id IS NULL
            OR order_id <= 0
            OR order_id <> TRUNC(order_id)
            THEN 'INVALID_ORDER_ID'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                customer_id IS NULL
                OR customer_id <= 0
                OR customer_id <> TRUNC(customer_id)
            )
            THEN 'INVALID_CUSTOMER_ID'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND NULLIF(order_status, '') IS NULL
            THEN 'INVALID_ORDER_STATUS'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                total_amount IS NULL
                OR total_amount < 0
            )
            THEN 'INVALID_TOTAL_AMOUNT'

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
            AND known_customer_id IS NULL
            THEN 'CUSTOMER_NOT_FOUND'

        ELSE NULL

    END

{% endmacro %}
