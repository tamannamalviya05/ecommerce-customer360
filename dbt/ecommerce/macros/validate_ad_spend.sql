{% macro validate_ad_spend() %}

    CASE

        WHEN NULLIF(TRIM(spend_id), '') IS NULL
            THEN 'MISSING_SPEND_ID'

        WHEN NULLIF(TRIM(campaign_id), '') IS NULL
            THEN 'MISSING_CAMPAIGN_ID'

        WHEN NULLIF(TRIM(campaign_name), '') IS NULL
            THEN 'MISSING_CAMPAIGN_NAME'

        WHEN NULLIF(TRIM(channel), '') IS NULL
            THEN 'MISSING_CHANNEL'

        WHEN channel NOT IN (
            'google_ads',
            'facebook_ads',
            'instagram_ads',
            'youtube_ads'
        )
            THEN 'INVALID_CHANNEL'

        WHEN spend_date IS NULL
            THEN 'INVALID_SPEND_DATE'

        WHEN NOT {{ ad_spend_is_numeric('raw_spend_amount') }}
            OR {{ ad_spend_is_negative('raw_spend_amount') }}
            THEN 'NEGATIVE_SPEND'

        WHEN spend_amount IS NULL
            THEN 'SPEND_AMOUNT_OUT_OF_RANGE'

        WHEN NOT {{ ad_spend_is_numeric('raw_clicks') }}
            OR NOT {{ ad_spend_is_numeric('raw_impressions') }}

            OR {{ ad_spend_is_negative('raw_clicks') }}
            OR {{ ad_spend_is_negative('raw_impressions') }}

            OR NOT {{ ad_spend_is_integer('raw_clicks') }}
            OR NOT {{ ad_spend_is_integer('raw_impressions') }}

            OR clicks IS NULL
            OR impressions IS NULL

            OR clicks > impressions

            THEN 'INVALID_CLICKS'

        WHEN currency IS NULL
            OR UPPER(TRIM(currency)) NOT IN (
                'USD', 'INR', 'EUR', 'GBP'
            )
            THEN 'INVALID_CURRENCY'

        WHEN NOT {{ ad_spend_is_numeric('raw_conversions') }}

            OR {{ ad_spend_is_negative('raw_conversions') }}

            OR NOT {{ ad_spend_is_integer('raw_conversions') }}

            OR conversions IS NULL

            OR conversions > clicks

            THEN 'INVALID_CONVERSIONS'

        ELSE NULL

    END

{% endmacro %}
