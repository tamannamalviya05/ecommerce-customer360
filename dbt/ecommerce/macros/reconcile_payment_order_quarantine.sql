{% macro reconcile_payment_order_quarantine(confirm=false) %}

    {% if execute %}

        {% if target.name != 'dev'
            or target.database | upper != 'C360_DEV' %}

            {{ exceptions.raise_compiler_error(
                "Payment-order reconciliation is restricted to DEV."
            ) }}

        {% endif %}

        {% set candidates_sql %}

            SELECT DISTINCT q.QUARANTINE_KEY

            FROM {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS q

            INNER JOIN {{ source('bronze', 'raw_payments') }} b
                ON q.SOURCE_RECORD_ID =
                    b.RAW_PAYLOAD:payment_id::STRING
                AND q.SOURCE_BATCH_ID = b._BATCH_ID
                AND q.RAW_PAYLOAD = b.RAW_PAYLOAD
                AND q.SOURCE_INGESTED_AT = b._INGESTED_AT

            INNER JOIN {{ ref('stg_payments') }} p
                ON p.PAYMENT_ID = TRIM(q.SOURCE_RECORD_ID)
                AND p.BATCH_ID = q.SOURCE_BATCH_ID
                AND p.INGESTED_AT = b._INGESTED_AT
                AND p.SOURCE_SYSTEM = b._SOURCE_SYSTEM

            WHERE q.SOURCE_TABLE = 'RAW_PAYMENTS'
              AND q.VALIDATION_RULE = 'ORDER_NOT_FOUND'
              AND q.STATUS = 'PENDING'

              AND (
                  SELECT COUNT(*)
                  FROM {{ source('bronze', 'raw_payments') }} original
                  WHERE TRIM(original.RAW_PAYLOAD:payment_id::STRING)
                        = p.PAYMENT_ID
                    AND original._BATCH_ID = p.BATCH_ID
              ) = 1

              AND NOT EXISTS (
                  SELECT 1
                  FROM {{ ref('q_payments_invalid') }} i
                  WHERE i.SOURCE_RECORD_ID = q.SOURCE_RECORD_ID
                    AND i.SOURCE_BATCH_ID = q.SOURCE_BATCH_ID
              )

              AND NOT EXISTS (
                  SELECT 1
                  FROM {{ target.database }}.QUARANTINE.QUARANTINE_CORRECTIONS c
                  WHERE c.QUARANTINE_KEY = q.QUARANTINE_KEY
                     OR (
                         c.SOURCE_TABLE = q.SOURCE_TABLE
                         AND c.SOURCE_RECORD_ID = q.SOURCE_RECORD_ID
                         AND c.SOURCE_BATCH_ID = q.SOURCE_BATCH_ID
                     )
              )

              AND NOT EXISTS (
                  SELECT 1
                  FROM {{ target.database }}.BRONZE.REPLAYED_RECORDS r
                  WHERE r.SOURCE_TABLE = q.SOURCE_TABLE
                    AND r.SOURCE_RECORD_ID = q.SOURCE_RECORD_ID
                    AND r.SOURCE_BATCH_ID = q.SOURCE_BATCH_ID
              )

        {% endset %}

        {% set count_sql %}

            SELECT COUNT(*)
            FROM (
                {{ candidates_sql }}
            ) candidates

        {% endset %}

        {% set result = run_query(count_sql) %}
        {% set eligible_count = result.rows[0][0] %}

        {% if not confirm %}

            {{ log(
                "Dry run: eligible quarantine records = "
                ~ eligible_count,
                info=true
            ) }}

        {% else %}

            {{ log(
                "Eligible quarantine records = "
                ~ eligible_count,
                info=true
            ) }}

            {% if eligible_count > 0 %}

                {% set update_sql %}

                    UPDATE {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS

                    SET
                        STATUS = 'RESOLVED',
                        RESOLVED_AT = CURRENT_TIMESTAMP(),
                        REPROCESS_BATCH_ID =
                            'AUTO_PAYMENT_ORDER_' || UUID_STRING()

                    WHERE SOURCE_TABLE = 'RAW_PAYMENTS'
                      AND VALIDATION_RULE = 'ORDER_NOT_FOUND'
                      AND STATUS = 'PENDING'
                      AND QUARANTINE_KEY IN (
                          {{ candidates_sql }}
                      )

                {% endset %}

                {% do run_query(update_sql) %}

                {{ log(
                    "Payment-order reconciliation executed.",
                    info=true
                ) }}

            {% else %}

                {{ log(
                    "No eligible quarantine records to reconcile.",
                    info=true
                ) }}

            {% endif %}

        {% endif %}

    {% endif %}

{% endmacro %}
