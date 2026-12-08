{% macro validate_payment() %}

    CASE

        WHEN NULLIF(TRIM(payment_id), '') IS NULL
            THEN 'MISSING_PAYMENT_ID'

        WHEN NULLIF(TRIM(order_id), '') IS NULL
            THEN 'MISSING_ORDER_ID'

        WHEN amount IS NULL OR amount <= 0
            THEN 'INVALID_AMOUNT'

        WHEN NOT REGEXP_LIKE(TRIM(order_id), '^[0-9]+$')
            OR TRY_TO_NUMBER(order_id, 38, 0) IS NULL
            OR TRY_TO_NUMBER(order_id, 38, 0) <= 0
            THEN 'INVALID_ORDER_ID'

        WHEN TRY_TO_DECIMAL(amount::STRING, 18, 2) IS NULL
            THEN 'AMOUNT_OUT_OF_RANGE'

        WHEN TRY_TO_DECIMAL(amount::STRING, 18, 2) <= 0
            THEN 'INVALID_AMOUNT'

        WHEN payment_status IS NULL
            OR UPPER(TRIM(payment_status)) NOT IN (
                'SUCCESS',
                'FAILED',
                'PENDING',
                'REFUNDED'
            )
            THEN 'UNKNOWN_PAYMENT_STATUS'

        WHEN customer_id IS NULL
            OR customer_id <= 0
            OR customer_id <> FLOOR(customer_id)
            THEN 'INVALID_CUSTOMER_ID'

        WHEN currency IS NULL
            OR UPPER(TRIM(currency)) NOT IN (
                'INR',
                'USD',
                'EUR',
                'GBP'
            )
            THEN 'INVALID_CURRENCY'

        WHEN NULLIF(TRIM(payment_method), '') IS NULL
            THEN 'MISSING_PAYMENT_METHOD'

        WHEN transaction_timestamp IS NULL
            THEN 'INVALID_TRANSACTION_TIMESTAMP'

        WHEN known_order_id IS NULL
            THEN 'ORDER_NOT_FOUND'

        WHEN known_order_customer_id IS NULL
            THEN 'CUSTOMER_MISMATCH'

        WHEN known_customer_id IS NULL
            THEN 'CUSTOMER_NOT_FOUND'

        ELSE NULL

    END

{% endmacro %}
