{% macro generate_fx_rate_source_id(payload_column) %}

    CONCAT(
        COALESCE(
            {{ payload_column }}:base_currency::STRING,
            'NULL'
        ),
        '_',
        COALESCE(
            {{ payload_column }}:quote_currency::STRING,
            'NULL'
        ),
        '_',
        COALESCE(
            {{ payload_column }}:rate_date::STRING,
            'NULL'
        )
    )

{% endmacro %}
