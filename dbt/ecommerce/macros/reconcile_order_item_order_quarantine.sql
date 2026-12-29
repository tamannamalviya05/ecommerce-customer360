{% macro reconcile_order_item_order_quarantine(confirm=false) %}

    {% set candidates_sql %}

        SELECT DISTINCT
            q.QUARANTINE_KEY

        FROM {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS q

        INNER JOIN {{ ref('int_order_item_cdc_history') }} h
            ON q.SOURCE_BATCH_ID = h.CDC_EVENT_ID
            AND q.SOURCE_RECORD_ID = h.ORDER_ITEM_ID::VARCHAR
            AND q.RAW_PAYLOAD = h.RAW_PAYLOAD

        WHERE q.SOURCE_TABLE = 'RAW_CDC_ORDER_ITEMS'

            AND q.VALIDATION_RULE = 'ORDER_NOT_FOUND'

            AND q.STATUS = 'PENDING'

            AND h.IS_REPLAYED = FALSE

            AND h.IS_DELETED = FALSE

            AND NOT EXISTS (

                SELECT 1

                FROM {{ ref('q_order_items_invalid') }} i

                WHERE i.SOURCE_BATCH_ID = q.SOURCE_BATCH_ID

            )

            AND NOT EXISTS (

                SELECT 1

                FROM {{ target.database }}.QUARANTINE.QUARANTINE_CORRECTIONS c

                WHERE c.QUARANTINE_KEY = q.QUARANTINE_KEY

                    OR (
                        c.SOURCE_TABLE = q.SOURCE_TABLE
                        AND c.SOURCE_BATCH_ID = q.SOURCE_BATCH_ID
                    )

            )

    {% endset %}


    {% if execute %}

        {% if target.name != 'dev' or target.database | upper != 'C360_DEV' %}

            {{ exceptions.raise_compiler_error(
                'Order item quarantine reconciliation is restricted to DEV.'
            ) }}

        {% endif %}


        {% set count_sql %}

            SELECT COUNT(*) AS ELIGIBLE_RECORDS

            FROM (

                {{ candidates_sql }}

            ) candidates

        {% endset %}


        {% set results = run_query(count_sql) %}

        {% set eligible_count = results.columns[0].values()[0] %}


        {% if not confirm %}

            {{ log(
                'Dry run: eligible quarantine records = '
                ~ eligible_count,
                info=true
            ) }}

        {% else %}


            {% set update_sql %}

                UPDATE
                    {{ target.database }}.QUARANTINE.QUARANTINED_RECORDS

                SET
                    STATUS = 'RESOLVED',

                    RESOLVED_AT = CURRENT_TIMESTAMP(),

                    REPROCESS_BATCH_ID =
                        'AUTO_ORDER_ITEM_ORDER_' || UUID_STRING()

                WHERE STATUS = 'PENDING'

                    AND SOURCE_TABLE = 'RAW_CDC_ORDER_ITEMS'

                    AND VALIDATION_RULE = 'ORDER_NOT_FOUND'

                    AND QUARANTINE_KEY IN (

                        {{ candidates_sql }}

                    )

            {% endset %}


            {% do run_query(update_sql) %}


            {{ log(
                'Reconciliation executed. Pre-update eligible records = '
                ~ eligible_count,
                info=true
            ) }}


        {% endif %}

    {% endif %}

{% endmacro %}
