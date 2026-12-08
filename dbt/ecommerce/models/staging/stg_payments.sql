{{ config(
    materialized='view',
    schema='staging',
    alias='stg_payments'
) }}

WITH extracted AS (

    SELECT

        {{ extract_payment_fields() }},

        _INGESTED_AT AS ingested_at,
        _SOURCE_SYSTEM AS source_system,
        _BATCH_ID AS batch_id

    FROM {{ ref('int_effective_payments') }}

),

deduplicated AS (

    SELECT *
    FROM extracted

    WHERE payment_id IS NOT NULL
      AND payment_id <> ''

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY payment_id
        ORDER BY
            ingested_at DESC NULLS LAST,
            batch_id DESC NULLS LAST
    ) = 1

),

order_checked AS (

    SELECT
        p.*,
        o.order_id AS known_order_id,
        oc.customer_id AS known_order_customer_id

    FROM deduplicated p

    LEFT JOIN {{ ref('int_known_orders') }} o
        ON REGEXP_LIKE(p.order_id, '^[0-9]+$')
        AND TRY_TO_NUMBER(p.order_id, 38, 0) = o.order_id

    LEFT JOIN {{ ref('int_known_order_customers') }} oc
        ON o.order_id = oc.order_id
        AND p.customer_id = oc.customer_id

),

customer_checked AS (

    SELECT
        p.*,
        c.customer_id AS known_customer_id

    FROM order_checked p

    LEFT JOIN {{ ref('int_known_customers') }} c
        ON p.customer_id = c.customer_id

),

validated AS (

    SELECT
        *,
        {{ validate_payment() }} AS validation_rule

    FROM customer_checked

),

valid_records AS (

    SELECT
        payment_id,
        order_id,

        customer_id::NUMBER(38, 0) AS customer_id,

        amount::NUMBER(18, 2) AS amount,

        currency,
        payment_method,
        payment_status,
        transaction_timestamp,
        ingested_at,
        source_system,
        batch_id

    FROM validated

    WHERE validation_rule IS NULL

)

SELECT * FROM valid_records
