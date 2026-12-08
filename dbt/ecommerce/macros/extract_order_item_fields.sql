{% macro extract_order_item_fields() %}

    TRY_TO_DECIMAL(
        order_item_data:order_item_id::STRING, 38, 12
    ) AS order_item_id,

    TRY_TO_DECIMAL(
        order_item_data:order_id::STRING, 38, 12
    ) AS order_id,

    TRY_TO_DECIMAL(
        order_item_data:product_id::STRING, 38, 12
    ) AS product_id,

    TRY_TO_DECIMAL(
        order_item_data:quantity::STRING, 38, 12
    ) AS quantity,

    TRY_TO_DECIMAL(
        order_item_data:unit_price::STRING, 18, 2
    ) AS unit_price,

    TRY_TO_DECIMAL(
        order_item_data:discount_amount::STRING, 18, 2
    ) AS discount_amount,

    TRY_TO_DECIMAL(
        order_item_data:tax_amount::STRING, 18, 2
    ) AS tax_amount,

    TRY_TO_DECIMAL(
        order_item_data:shipping_amount::STRING, 18, 2
    ) AS shipping_amount,

    TRY_TO_DECIMAL(
        order_item_data:line_total::STRING, 18, 2
    ) AS line_total,

    TRY_TO_TIMESTAMP_TZ(
        order_item_data:created_at::STRING
    ) AS created_at,

    TRY_TO_TIMESTAMP_TZ(
        order_item_data:updated_at::STRING
    ) AS updated_at,

    RAW_PAYLOAD:payload:op::STRING AS cdc_operation,

    TRY_TO_NUMBER(
        RAW_PAYLOAD:payload:source:ts_ns::STRING
    ) AS source_ts_ns,

    RAW_PAYLOAD:payload:source:file::STRING AS source_file,

    TRY_TO_NUMBER(
        RAW_PAYLOAD:payload:source:pos::STRING
    ) AS source_position,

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
