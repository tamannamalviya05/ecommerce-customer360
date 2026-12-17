SELECT *

FROM {{ ref('fact_clickstream') }}

WHERE event_count <> 1

   OR is_page_view IS DISTINCT FROM
       (event_type = 'page_view')

   OR is_product_view IS DISTINCT FROM
       (event_type = 'product_view')

   OR is_add_to_cart IS DISTINCT FROM
       (event_type = 'add_to_cart')

   OR is_checkout_started IS DISTINCT FROM
       (event_type = 'checkout_started')

   OR is_purchase IS DISTINCT FROM
       (event_type = 'purchase')

   OR is_remove_from_cart IS DISTINCT FROM
       (event_type = 'remove_from_cart')

   OR (
       IFF(is_page_view, 1, 0)
       + IFF(is_product_view, 1, 0)
       + IFF(is_add_to_cart, 1, 0)
       + IFF(is_checkout_started, 1, 0)
       + IFF(is_purchase, 1, 0)
       + IFF(is_remove_from_cart, 1, 0)
   ) <> 1
