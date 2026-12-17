
WITH expected_payments AS (

    SELECT DISTINCT
        payment_id

    FROM {{ ref('stg_payments') }}

),

existing_payments AS (

    SELECT
        payment_id

    FROM {{ ref('fact_payment') }}

)

SELECT
    f.payment_id

FROM existing_payments f

LEFT JOIN expected_payments e
    ON f.payment_id = e.payment_id

WHERE e.payment_id IS NULL
