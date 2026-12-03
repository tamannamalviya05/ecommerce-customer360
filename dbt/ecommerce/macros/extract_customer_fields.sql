
{% macro extract_customer_fields() %}

    TRY_TO_DECIMAL(
        customer_data:customer_id::STRING,
        38,
        12
    ) AS customer_id,

    CASE
        WHEN IS_NULL_VALUE(customer_data:first_name)
            THEN NULL
        ELSE TRIM(customer_data:first_name::STRING)
    END AS first_name,

    CASE
        WHEN IS_NULL_VALUE(customer_data:last_name)
            THEN NULL
        ELSE TRIM(customer_data:last_name::STRING)
    END AS last_name,

    CASE
        WHEN IS_NULL_VALUE(customer_data:email)
            THEN NULL
        ELSE LOWER(TRIM(customer_data:email::STRING))
    END AS email,

    CASE
        WHEN IS_NULL_VALUE(customer_data:city)
            THEN NULL
        ELSE TRIM(customer_data:city::STRING)
    END AS city,

    CASE
        WHEN IS_NULL_VALUE(customer_data:country)
            THEN NULL
        ELSE TRIM(customer_data:country::STRING)
    END AS country,

    TRY_TO_TIMESTAMP_TZ(
        customer_data:created_at::STRING
    ) AS created_at,

    TRY_TO_TIMESTAMP_TZ(
        customer_data:updated_at::STRING
    ) AS updated_at,

    RAW_PAYLOAD:payload:op::STRING AS cdc_operation,

    TRY_TO_NUMBER(
        RAW_PAYLOAD:payload:source:ts_ns::STRING
    ) AS source_ts_ns,

    TRY_TO_NUMBER(
        RAW_PAYLOAD:payload:source:pos::STRING
    ) AS source_position,

    RAW_PAYLOAD:payload:source:file::STRING
        AS source_file,

    TRY_TO_NUMBER(
        RAW_PAYLOAD:payload:source:row::STRING
    ) AS source_row,

    TRY_TO_NUMBER(
        RAW_PAYLOAD:payload:ts_ms::STRING
    ) AS event_ts_ms,

    _INGESTED_AT AS ingested_at,

    _SOURCE_SYSTEM AS source_system,

    _BATCH_ID AS batch_id,

    REGEXP_REPLACE(
        _BATCH_ID,
        '-[0-9]+-[0-9]+$',
        ''
    ) AS kafka_topic,

    TRY_TO_NUMBER(
       SPLIT_PART(_BATCH_ID, '-', -2)
    ) AS kafka_partition,

    TRY_TO_NUMBER(
       SPLIT_PART(_BATCH_ID, '-', -1)
    ) AS kafka_offset

{% endmacro %}
