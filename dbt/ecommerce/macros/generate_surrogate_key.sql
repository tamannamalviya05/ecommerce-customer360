{% macro generate_surrogate_key(namespace, fields) %}

    {%- if namespace is not string or not namespace | trim -%}
        {{ exceptions.raise_compiler_error(
            "generate_surrogate_key requires a non-empty namespace."
        ) }}
    {%- endif -%}

    {%- if fields is string or fields is not sequence or fields | length == 0 -%}
        {{ exceptions.raise_compiler_error(
            "generate_surrogate_key requires a non-empty list of fields."
        ) }}
    {%- endif -%}

    (
        TO_NUMBER(
            SUBSTR(
                SHA2(
                    TO_JSON(
                        ARRAY_CONSTRUCT(
                            '{{ namespace | replace("'", "''") }}'
                            {% for field in fields %}
                                , {{ field }}
                            {% endfor %}
                        )
                    ),
                    256
                ),
                1,
                31
            ),
            REPEAT('X', 31),
            38,
            0
        ) + 1
    )::NUMBER(38,0)

{% endmacro %}