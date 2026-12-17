
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='payment_id',
    schema='silver',
    alias='fact_payment',
    on_schema_change='sync_all_columns'
) }}

WITH payments AS (

    SELECT
        payment_id,
        order_id,
        customer_id,
        amount,
        currency,
        payment_method,
        payment_status,
        transaction_timestamp,

        TO_DATE(
            CONVERT_TIMEZONE('UTC', transaction_timestamp)
        ) AS payment_date,

        ingested_at,
        source_system,
        batch_id

    FROM {{ ref('stg_payments') }}

),

customer_dimension AS (

    SELECT
        customer_key,
        customer_id,
        created_at,
        valid_from,
        valid_to,
        is_deleted,

        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY valid_from, customer_key
        ) AS version_number

    FROM {{ ref('dim_customer') }}

    WHERE is_unknown = FALSE

),

date_dimension AS (

    SELECT
        date_key,
        full_date

    FROM {{ ref('dim_date') }}

    WHERE is_unknown = FALSE

),

fx_rates AS (

    SELECT
        rate_date,
        exchange_rate

    FROM {{ ref('stg_fx_rates') }}

    WHERE base_currency = 'USD'
      AND quote_currency = 'INR'
      AND exchange_rate > 0

),

payments_with_fx AS (

    SELECT
        p.*,
        fx.rate_date AS fx_rate_date,
        fx.exchange_rate

    FROM payments p

    LEFT JOIN fx_rates fx
        ON p.currency = 'INR'
        AND fx.rate_date <= p.payment_date

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY p.payment_id
        ORDER BY fx.rate_date DESC NULLS LAST
    ) = 1

),

enriched_payments AS (

    SELECT

        {{ generate_surrogate_key(
            'FACT_PAYMENT',
            ['p.payment_id']
        ) }} AS payment_key,

        p.payment_id,
        p.order_id,

        COALESCE(
            c.customer_key, -1
        )::NUMBER(38,0) AS customer_key,

        -1::NUMBER(38,0) AS channel_key,

        COALESCE(
            d.date_key, -1
        )::NUMBER(38,0) AS date_key,

        p.customer_id,
        p.payment_method,
        p.payment_status,
        p.currency,
        p.amount,

        CASE
            WHEN p.currency = 'INR'
                THEN p.amount
        END::NUMBER(38,2) AS amount_inr,

        CASE
            WHEN p.payment_status = 'SUCCESS'
                THEN p.amount
            ELSE 0
        END::NUMBER(38,2) AS successful_amount,

        CASE
            WHEN p.payment_status = 'FAILED'
                THEN p.amount
            ELSE 0
        END::NUMBER(38,2) AS failed_amount,

        CASE
            WHEN p.payment_status = 'PENDING'
                THEN p.amount
            ELSE 0
        END::NUMBER(38,2) AS pending_amount,

        CASE
            WHEN p.payment_status = 'REFUNDED'
                THEN p.amount
            ELSE 0
        END::NUMBER(38,2) AS refund_amount,

        CASE
            WHEN p.currency = 'USD' THEN 1
            ELSE p.exchange_rate
        END AS exchange_rate,

        p.fx_rate_date,

        CASE
            WHEN p.currency = 'USD'
                THEN p.amount

            WHEN p.currency = 'INR'
                AND p.exchange_rate > 0
                THEN p.amount / p.exchange_rate

            ELSE NULL
        END::NUMBER(38,2) AS amount_usd,

        CASE
            WHEN p.payment_status <> 'REFUNDED'
                THEN 0

            WHEN p.currency = 'USD'
                THEN p.amount

            WHEN p.currency = 'INR'
                AND p.exchange_rate > 0
                THEN p.amount / p.exchange_rate

            ELSE NULL
        END::NUMBER(38,2) AS refund_amount_usd,

        CASE
            WHEN p.currency = 'USD'
                THEN 'BASE_CURRENCY'

            WHEN p.currency = 'INR'
                AND p.exchange_rate IS NOT NULL
                THEN 'MATCHED'

            WHEN p.currency = 'INR'
                THEN 'MISSING_HISTORICAL_FX'

            ELSE 'UNSUPPORTED_CURRENCY'
        END AS fx_mapping_status,

        CASE
            WHEN c.customer_key IS NULL
                THEN 'UNKNOWN'

            WHEN p.transaction_timestamp < c.valid_from
                THEN 'INFERRED_INITIAL_VERSION'

            ELSE 'OBSERVED_TEMPORAL_MATCH'
        END AS customer_mapping_status,

        COALESCE(
            p.transaction_timestamp < c.valid_from,
            FALSE
        ) AS is_customer_history_inferred,

        p.payment_date,
        p.transaction_timestamp,
        p.ingested_at,
        p.source_system,
        p.batch_id

    FROM payments_with_fx p

    LEFT JOIN customer_dimension c

        ON p.customer_id = c.customer_id
        AND c.is_deleted = FALSE

        AND (

            (
                p.transaction_timestamp >= c.valid_from

                AND (
                    p.transaction_timestamp < c.valid_to
                    OR c.valid_to IS NULL
                )
            )

            OR

            (
                c.version_number = 1
                AND p.transaction_timestamp >= c.created_at
                AND p.transaction_timestamp < c.valid_from
            )

        )

    LEFT JOIN date_dimension d
        ON p.payment_date = d.full_date

),

candidate_facts AS (

    SELECT *
    FROM enriched_payments

)

{% if is_incremental() %}

, existing_facts AS (

    SELECT
        payment_key,
        payment_id,
        order_id,
        customer_key,
        channel_key,
        date_key,
        customer_id,
        payment_method,
        payment_status,
        currency,
        amount,
        amount_inr,
        successful_amount,
        failed_amount,
        pending_amount,
        refund_amount,
        exchange_rate,
        fx_rate_date,
        amount_usd,
        refund_amount_usd,
        fx_mapping_status,
        customer_mapping_status,
        is_customer_history_inferred,
        payment_date,
        transaction_timestamp,
        ingested_at,
        source_system,
        batch_id

    FROM {{ this }}

),

new_or_modified_facts AS (

    SELECT *
    FROM candidate_facts

    EXCEPT

    SELECT *
    FROM existing_facts

)

SELECT *
FROM new_or_modified_facts

{% else %}

SELECT *
FROM candidate_facts

{% endif %}
