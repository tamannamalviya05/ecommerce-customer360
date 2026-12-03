SELECT *

FROM {{ ref('int_customer_cdc_history') }}

WHERE kafka_topic IS NULL
   OR kafka_topic <> 'ecommerce.ecommerce.customers'
   OR kafka_partition IS NULL
   OR kafka_partition < 0
   OR kafka_offset IS NULL
   OR kafka_offset < 0
   OR NOT REGEXP_LIKE(
       cdc_event_id,
       'ecommerce[.]ecommerce[.]customers-[0-9]+-[0-9]+'
   )
