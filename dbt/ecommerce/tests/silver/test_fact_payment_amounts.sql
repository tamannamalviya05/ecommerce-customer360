SELECT *

FROM {{ ref('fact_payment') }}

WHERE amount < 0

   OR successful_amount <>
       CASE WHEN payment_status = 'SUCCESS'
            THEN amount ELSE 0 END

   OR failed_amount <>
       CASE WHEN payment_status = 'FAILED'
            THEN amount ELSE 0 END

   OR pending_amount <>
       CASE WHEN payment_status = 'PENDING'
            THEN amount ELSE 0 END

   OR refund_amount <>
       CASE WHEN payment_status = 'REFUNDED'
            THEN amount ELSE 0 END

   OR amount <> (
       successful_amount
       + failed_amount
       + pending_amount
       + refund_amount
   )

   OR (
       currency = 'INR'
       AND amount_inr IS DISTINCT FROM amount
   )
