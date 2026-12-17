WITH expected AS (

    SELECT
        payment_id,
        COUNT(*) AS expected_count

    FROM {{ ref('stg_payments') }}

    GROUP BY payment_id

),

actual AS (

    SELECT
        payment_id,
        COUNT(*) AS actual_count

    FROM {{ ref('fact_payment') }}

    GROUP BY payment_id

)

SELECT
    COALESCE(e.payment_id, a.payment_id) AS payment_id,
    e.expected_count,
    a.actual_count

FROM expected e

FULL OUTER JOIN actual a
    ON e.payment_id = a.payment_id

WHERE COALESCE(e.expected_count, 0) <> 1
   OR COALESCE(a.actual_count, 0) <> 1
