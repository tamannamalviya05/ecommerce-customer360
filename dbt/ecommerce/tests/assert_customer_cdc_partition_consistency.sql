SELECT
    customer_id,
    COUNT(DISTINCT kafka_partition) AS partition_count

FROM {{ ref('int_customer_cdc_history') }}

GROUP BY customer_id

HAVING COUNT(DISTINCT kafka_partition) > 1
