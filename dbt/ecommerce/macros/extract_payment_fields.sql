{% macro extract_payment_fields() %}

    TRIM(
        RAW_PAYLOAD:payment_id::STRING
    ) AS payment_id,

    TRIM(
        RAW_PAYLOAD:order_id::STRING
    ) AS order_id,

    TRY_TO_DECIMAL(
        RAW_PAYLOAD:customer_id::STRING,
        38, 12
    ) AS customer_id,

    TRY_TO_DECIMAL(
        RAW_PAYLOAD:amount::STRING,
        38, 12
    ) AS amount,

    UPPER(
        TRIM(RAW_PAYLOAD:currency::STRING)
    ) AS currency,

    LOWER(
        TRIM(RAW_PAYLOAD:payment_method::STRING)
    ) AS payment_method,

    UPPER(
        TRIM(RAW_PAYLOAD:payment_status::STRING)
    ) AS payment_status,

    TRY_TO_TIMESTAMP_TZ(
        RAW_PAYLOAD:transaction_timestamp::STRING
    ) AS transaction_timestamp

{% endmacro %}
