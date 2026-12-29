{% macro reconcile_order_customer_quarantine(confirm=false) %}

    {% set candidates_sql %}

        SELECT DISTINCT
            q.quarantine_key

        FROM
            {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS q

        INNER JOIN {{ ref('int_order_cdc_history') }} h

            ON q.source_batch_id = h.cdc_event_id

            AND q.source_record_id = h.order_id::VARCHAR

            AND q.raw_payload = h.raw_payload

        WHERE q.source_table = 'RAW_CDC_ORDERS'

          AND q.validation_rule = 'CUSTOMER_NOT_FOUND'

          AND q.status = 'PENDING'

          AND h.is_replayed = FALSE

          AND h.is_deleted = FALSE

          AND NOT EXISTS (

              SELECT 1

              FROM {{ ref('q_orders_invalid') }} i

              WHERE i.source_batch_id = q.source_batch_id

          )

          AND NOT EXISTS (

              SELECT 1

              FROM
                  {{ target.database }}.QUARANTINE.QUARANTINE_CORRECTIONS c

              WHERE c.quarantine_key = q.quarantine_key

                 OR (
                     c.source_table = q.source_table
                     AND c.source_batch_id = q.source_batch_id
                 )

          )

    {% endset %}

    {% if execute %}

        {% if target.name != 'dev' or target.database | upper != 'C360_DEV' %}

            {{ exceptions.raise_compiler_error(
                "Automatic reconciliation is currently restricted to DEV."
            ) }}

        {% endif %}

        {% if not confirm %}

            {% set candidates = run_query(candidates_sql) %}

            {{ log(
                "Dry run: eligible quarantine records = "
                ~ (candidates.rows | length),
                info=True
            ) }}

        {% else %}

            {% set reconcile_sql %}

                UPDATE
                    {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS

                SET
                    status = 'RESOLVED',

                    resolved_at = CURRENT_TIMESTAMP(),

                    reprocess_batch_id =
                        'AUTO_ORDER_CUSTOMER_' || UUID_STRING()

                WHERE status = 'PENDING'

                  AND source_table = 'RAW_CDC_ORDERS'

                  AND validation_rule = 'CUSTOMER_NOT_FOUND'

                  AND quarantine_key IN (

                      {{ candidates_sql }}

                  )

            {% endset %}

            {% do run_query(reconcile_sql) %}

            {{ log(
                "Order customer quarantine reconciliation completed.",
                info=True
            ) }}

        {% endif %}

    {% endif %}

{% endmacro %}
