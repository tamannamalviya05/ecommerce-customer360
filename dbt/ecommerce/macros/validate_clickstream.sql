
{% macro validate_clickstream() %}

    CASE

        WHEN NULLIF(event_id, '') IS NULL
            THEN 'MISSING_EVENT_ID'

        WHEN NULLIF(session_id, '') IS NULL
            THEN 'MISSING_SESSION_ID'

        WHEN event_type IS NULL
            OR event_type NOT IN (
                'page_view',
                'product_view',
                'add_to_cart',
                'remove_from_cart',
                'checkout_started',
                'purchase'
            )
            THEN 'INVALID_EVENT_TYPE'

        WHEN event_timestamp IS NULL
            THEN 'INVALID_EVENT_TIMESTAMP'

        WHEN customer_id IS NULL
            OR customer_id <= 0
            OR customer_id <> TRUNC(customer_id)
            THEN 'INVALID_CUSTOMER_ID'

        WHEN device_type IS NULL
            OR device_type NOT IN (
                'desktop',
                'mobile',
                'tablet'
            )
            THEN 'INVALID_DEVICE_TYPE'

        WHEN event_type IN (
                'product_view',
                'add_to_cart',
                'remove_from_cart',
                'purchase'
            )
            AND raw_product_id IS NULL
            THEN 'MISSING_PRODUCT_ID'

        WHEN raw_product_id IS NOT NULL
            AND (
                product_id IS NULL
                OR product_id <= 0
                OR product_id <> TRUNC(product_id)
            )
            THEN 'INVALID_PRODUCT_ID'

        WHEN NULLIF(page_url, '') IS NULL
            THEN 'MISSING_PAGE_URL'

        WHEN referrer IS NULL
            OR referrer NOT IN (
                'direct',
                'google',
                'facebook',
                'email',
                'instagram'
            )
            THEN 'INVALID_REFERRER'

        WHEN known_customer_id IS NULL
            THEN 'CUSTOMER_NOT_FOUND'

        WHEN product_id IS NOT NULL
            AND known_product_id IS NULL
            THEN 'PRODUCT_NOT_FOUND'

        ELSE NULL

    END

{% endmacro %}
