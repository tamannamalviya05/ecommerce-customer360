WITH source_totals AS (

    SELECT
        currency,
        payment_status,
        COUNT(*) AS total_rows,
        SUM(amount) AS total_amount

    FROM {{ ref('stg_payments') }}

    GROUP BY currency, payment_status

),

fact_totals AS (

    SELECT
        currency,
        payment_status,
        COUNT(*) AS total_rows,
        SUM(amount) AS total_amount

    FROM {{ ref('fact_payment') }}

    GROUP BY currency, payment_status

)

SELECT
    s.currency AS source_currency,
    f.currency AS fact_currency,
    s.payment_status AS source_status,
    f.payment_status AS fact_status,
    s.total_rows AS source_rows,
    f.total_rows AS fact_rows,
    s.total_amount AS source_amount,
    f.total_amount AS fact_amount

FROM source_totals s

FULL OUTER JOIN fact_totals f
    ON s.currency = f.currency
    AND s.payment_status = f.payment_status

WHERE s.total_rows IS DISTINCT FROM f.total_rows
   OR s.total_amount IS DISTINCT FROM f.total_amount
