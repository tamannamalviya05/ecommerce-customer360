
{{ config(
    materialized='view',
    schema='staging',
    alias='stg_customers'
) }}

WITH customer_history AS (

    SELECT *
    FROM {{ ref('int_customer_cdc_history') }}

),

latest_customer_state AS (

    SELECT *

    FROM customer_history

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY customer_id
        ORDER BY
            kafka_offset DESC NULLS LAST,
            source_ts_ns DESC NULLS LAST,
            source_file DESC NULLS LAST,
            source_position DESC NULLS LAST,
            source_row DESC NULLS LAST,
            event_ts_ms DESC NULLS LAST,
            ingested_at DESC NULLS LAST,
            batch_id DESC NULLS LAST
    ) = 1

),

active_customers AS (

    SELECT
        customer_id,
        first_name,
        last_name,
        email,
        city,
        country,
        created_at,
        updated_at,
        source_system,
        cdc_operation,
        ingested_at

    FROM latest_customer_state l

    WHERE l.is_deleted = FALSE

        AND NOT EXISTS (

            SELECT 1

            FROM {{ ref('int_customer_cdc_blocked') }} b

            WHERE b.customer_id = l.customer_id

        )

)

SELECT *
FROM active_customers
