{% macro validate_fx_rate() %}

    CASE

        WHEN base_currency IS NULL
            THEN 'MISSING_BASE_CURRENCY'

        WHEN quote_currency IS NULL
            THEN 'MISSING_QUOTE_CURRENCY'

        WHEN LENGTH(base_currency) <> 3
          OR LENGTH(quote_currency) <> 3
            THEN 'INVALID_CURRENCY_CODE_LENGTH'

        WHEN NOT REGEXP_LIKE(base_currency, '[A-Z]{3}')
          OR NOT REGEXP_LIKE(quote_currency, '[A-Z]{3}')
            THEN 'INVALID_CURRENCY_CODE'

        WHEN base_currency = quote_currency
            THEN 'SAME_BASE_AND_QUOTE_CURRENCY'

        WHEN exchange_rate IS NULL
          OR exchange_rate <= 0
            THEN 'INVALID_EXCHANGE_RATE'

        WHEN rate_date IS NULL
            THEN 'INVALID_RATE_DATE'

        ELSE NULL

    END

{% endmacro %}
