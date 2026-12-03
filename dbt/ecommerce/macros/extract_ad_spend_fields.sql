{% macro extract_ad_spend_fields() %}

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:spend_id) = 'VARCHAR'
            THEN TRIM(RAW_PAYLOAD:spend_id::STRING)
    END AS spend_id,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:campaign_id) = 'VARCHAR'
            THEN TRIM(RAW_PAYLOAD:campaign_id::STRING)
    END AS campaign_id,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:campaign_name) = 'VARCHAR'
            THEN TRIM(RAW_PAYLOAD:campaign_name::STRING)
    END AS campaign_name,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:channel) = 'VARCHAR'
            THEN LOWER(TRIM(RAW_PAYLOAD:channel::STRING))
    END AS channel,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:spend_date) = 'VARCHAR'
            AND REGEXP_LIKE(
                RAW_PAYLOAD:spend_date::STRING,
                '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
            )
            THEN TRY_TO_DATE(
                RAW_PAYLOAD:spend_date::STRING,
                'YYYY-MM-DD'
            )
    END AS spend_date,

    TRIM(RAW_PAYLOAD:spend_amount::STRING)
        AS raw_spend_amount,

    TRY_TO_DECIMAL(
        TRIM(RAW_PAYLOAD:spend_amount::STRING),
        18, 2
    ) AS spend_amount,

    CASE
        WHEN TYPEOF(RAW_PAYLOAD:currency) = 'VARCHAR'
            THEN UPPER(TRIM(RAW_PAYLOAD:currency::STRING))
    END AS currency,

    TRIM(RAW_PAYLOAD:impressions::STRING)
        AS raw_impressions,

    TRY_TO_DECIMAL(
        TRIM(RAW_PAYLOAD:impressions::STRING),
        26, 0
    ) AS impressions,

    TRIM(RAW_PAYLOAD:clicks::STRING)
        AS raw_clicks,

    TRY_TO_DECIMAL(
        TRIM(RAW_PAYLOAD:clicks::STRING),
        26, 0
    ) AS clicks,

    TRIM(RAW_PAYLOAD:conversions::STRING)
        AS raw_conversions,

    TRY_TO_DECIMAL(
        TRIM(RAW_PAYLOAD:conversions::STRING),
        26, 0
    ) AS conversions

{% endmacro %}
