
{% macro validate_customer() %}

    CASE

        WHEN cdc_operation IS NULL
            OR cdc_operation NOT IN ('c', 'u', 'r', 'd')
            THEN 'INVALID_CDC_OPERATION'

        WHEN customer_id IS NULL
            OR customer_id <= 0
            OR customer_id <> TRUNC(customer_id)
            THEN 'INVALID_CUSTOMER_ID'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                NULLIF(first_name, '') IS NULL
                OR NULLIF(last_name, '') IS NULL
            )
            THEN 'MISSING_CUSTOMER_NAME'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND (
                NULLIF(email, '') IS NULL
                OR email NOT LIKE '%@%'
            )
            THEN 'INVALID_EMAIL'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND created_at IS NULL
            THEN 'INVALID_CREATED_AT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND updated_at IS NULL
            THEN 'INVALID_UPDATED_AT'

        WHEN cdc_operation IN ('c', 'u', 'r')
            AND updated_at < created_at
            THEN 'INVALID_TIMESTAMP_SEQUENCE'

        ELSE NULL

    END

{% endmacro %}
