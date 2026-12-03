{% macro merge_all_quarantine() %}

    {% set quarantine_models = [
        'q_customers_invalid',
        'q_orders_invalid',
        'q_order_items_invalid',
        'q_payments_invalid',
        'q_clickstream_invalid',
        'q_vendor_catalog_invalid',
        'q_ad_spend_invalid',
        'q_fx_rates_invalid'
    ] %}

    {% if execute %}

        {{ log(
            "Starting quarantine MERGE for all sources.",
            info=True
        ) }}

        {% for model_name in quarantine_models %}

            {% do merge_quarantine(model_name) %}

        {% endfor %}

        {{ log(
            "All eight quarantine MERGE operations completed.",
            info=True
        ) }}

    {% endif %}

{% endmacro %}
