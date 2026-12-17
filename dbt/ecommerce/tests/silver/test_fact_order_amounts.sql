SELECT *

FROM {{ ref('fact_order') }}

WHERE quantity <= 0
   OR unit_price < 0
   OR discount_amount < 0
   OR tax_amount < 0
   OR shipping_amount < 0
   OR gross_amount < 0
   OR net_amount < 0
   OR ABS(gross_amount - quantity * unit_price) > 0.01
   OR ABS(net_amount - (gross_amount - discount_amount)) > 0.01
