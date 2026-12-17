WITH expected_fx AS (

    SELECT
        p.payment_id,
        MAX(fx.rate_date) AS expected_rate_date

    FROM {{ ref('stg_payments') }} p

    LEFT JOIN {{ ref('stg_fx_rates') }} fx
        ON fx.base_currency = 'USD'
        AND fx.quote_currency = 'INR'
        AND fx.exchange_rate > 0
        AND fx.rate_date <= TO_DATE(
            CONVERT_TIMEZONE('UTC', p.transaction_timestamp)
        )

    WHERE p.currency = 'INR'

    GROUP BY p.payment_id

)

SELECT f.*

FROM {{ ref('fact_payment') }} f

INNER JOIN expected_fx e
    ON f.payment_id = e.payment_id

LEFT JOIN {{ ref('stg_fx_rates') }} fx
    ON fx.base_currency = 'USD'
    AND fx.quote_currency = 'INR'
    AND fx.rate_date = e.expected_rate_date

WHERE f.fx_rate_date IS DISTINCT FROM e.expected_rate_date

   OR (
       e.expected_rate_date IS NOT NULL
       AND (
           f.fx_mapping_status <> 'MATCHED'
           OR f.exchange_rate IS DISTINCT FROM fx.exchange_rate
           OR f.amount_usd IS NULL
           OR ABS(
               f.amount_usd -
               ROUND(f.amount / NULLIF(fx.exchange_rate, 0), 2)
           ) > 0.01
       )
   )

   OR (
       e.expected_rate_date IS NULL
       AND (
           f.fx_mapping_status <> 'MISSING_HISTORICAL_FX'
           OR f.amount_usd IS NOT NULL
           OR f.exchange_rate IS NOT NULL
       )
   )

   OR f.refund_amount_usd IS DISTINCT FROM (
       CASE
           WHEN f.payment_status <> 'REFUNDED' THEN 0
           ELSE f.amount_usd
       END
   )
