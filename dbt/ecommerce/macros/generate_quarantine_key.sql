{% macro generate_quarantine_key(
    source_table,
    source_batch_id,
    source_record_id,
    raw_payload,
    validation_rule
) %}

    SHA2(
        TO_JSON(
            ARRAY_CONSTRUCT(
                {{ source_table }},
                {{ source_batch_id }},
                {{ source_record_id }},
                HASH({{ raw_payload }}),
                {{ validation_rule }}
            )
        ),
        256
    )

{% endmacro %}
