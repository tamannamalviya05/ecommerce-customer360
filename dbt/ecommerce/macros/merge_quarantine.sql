{% macro merge_quarantine(model_name) %}

    {% set merge_sql %}

        MERGE INTO
            {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS AS tgt

        USING (

            SELECT
                quarantine_key,
                source_table,
                source_record_id,
                raw_payload,
                validation_rule,
                failure_reason,
                source_batch_id,
                source_ingested_at

            FROM {{ ref(model_name) }}

            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY quarantine_key
                ORDER BY source_ingested_at DESC
            ) = 1

        ) AS src

        ON tgt.quarantine_key = src.quarantine_key

        WHEN NOT MATCHED THEN

            INSERT (
                quarantine_key,
                source_table,
                source_record_id,
                raw_payload,
                validation_rule,
                failure_reason,
                source_batch_id,
                source_ingested_at,
                quarantined_at,
                status
            )

            VALUES (
                src.quarantine_key,
                src.source_table,
                src.source_record_id,
                src.raw_payload,
                src.validation_rule,
                src.failure_reason,
                src.source_batch_id,
                src.source_ingested_at,
                CURRENT_TIMESTAMP(),
                'PENDING'
            )

    {% endset %}

    {% if execute %}

        {% do run_query(merge_sql) %}

        {{ log(
            "Quarantine MERGE completed for " ~ model_name,
            info=True
        ) }}

    {% endif %}

{% endmacro %}
