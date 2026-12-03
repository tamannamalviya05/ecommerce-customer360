
{% macro extract_clickstream_fields() %}

    TRIM(
        RAW_PAYLOAD:event_id::STRING
    ) AS event_id,

    TRIM(
        RAW_PAYLOAD:session_id::STRING
    ) AS session_id,

    TRY_TO_DECIMAL(
        RAW_PAYLOAD:customer_id::STRING,
        38,
        12
    ) AS customer_id,

    TRY_TO_DECIMAL(
        RAW_PAYLOAD:product_id::STRING,
        38,
        12
    ) AS product_id,

    NULLIF(
       TRIM(RAW_PAYLOAD:product_id::STRING),
         'null'
    ) AS raw_product_id,

    LOWER(TRIM(
        RAW_PAYLOAD:event_type::STRING
    )) AS event_type,

    TRY_TO_TIMESTAMP_TZ(
        RAW_PAYLOAD:event_timestamp::STRING
    ) AS event_timestamp,

    TRIM(
        RAW_PAYLOAD:page_url::STRING
    ) AS page_url,

    LOWER(TRIM(
        RAW_PAYLOAD:device_type::STRING
    )) AS device_type,

    LOWER(TRIM(
        RAW_PAYLOAD:referrer::STRING
    )) AS referrer

{% endmacro %}
