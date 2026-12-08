{% macro extract_fx_rate_fields() %}

    CASE
        WHEN RAW_PAYLOAD:base_currency IS NULL
          OR IS_NULL_VALUE(RAW_PAYLOAD:base_currency)
          OR TYPEOF(RAW_PAYLOAD:base_currency) <> 'VARCHAR'
        THEN NULL

        ELSE NULLIF(
            UPPER(
                REGEXP_REPLACE(
                    RAW_PAYLOAD:base_currency::STRING,
                    '^[[:space:]]+|[[:space:]]+$',
                    ''
                )
            ),
            ''
        )
    END AS base_currency,

    CASE
        WHEN RAW_PAYLOAD:quote_currency IS NULL
          OR IS_NULL_VALUE(RAW_PAYLOAD:quote_currency)
          OR TYPEOF(RAW_PAYLOAD:quote_currency) <> 'VARCHAR'
        THEN NULL

        ELSE NULLIF(
            UPPER(
                REGEXP_REPLACE(
                    RAW_PAYLOAD:quote_currency::STRING,
                    '^[[:space:]]+|[[:space:]]+$',
                    ''
                )
            ),
            ''
        )
    END AS quote_currency,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:exchange_rate) IN (
            'INTEGER',
            'DECIMAL',
            'DOUBLE',
            'VARCHAR'
        )
        THEN TRY_TO_DECIMAL(
            RAW_PAYLOAD:exchange_rate::STRING,
            20,
            8
        )

        ELSE NULL
    END AS exchange_rate,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:rate_date) = 'VARCHAR'

          AND REGEXP_LIKE(
              RAW_PAYLOAD:rate_date::STRING,
              '[0-9]{4}-[0-9]{2}-[0-9]{2}'
          )

          AND LEFT(
              RAW_PAYLOAD:rate_date::STRING,
              4
          ) <> '0000'

        THEN TRY_TO_DATE(
            RAW_PAYLOAD:rate_date::STRING,
            'YYYY-MM-DD'
        )

        ELSE NULL
    END AS rate_date

{% endmacro %}
