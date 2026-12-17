
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='event_id',
    schema='silver',
    alias='fact_clickstream',
    on_schema_change='sync_all_columns'
) }}

WITH clickstream AS (

    SELECT
        event_id,
        session_id,
        customer_id,
        product_id,
        event_type,
        event_timestamp,

        TO_DATE(
            CONVERT_TIMEZONE('UTC', event_timestamp)
        ) AS event_date,

        page_url,
        device_type,
        referrer,

        LOWER(TRIM(referrer)) AS channel_code,

        ingested_at,
        source_system,
        batch_id

    FROM {{ ref('stg_clickstream') }}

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

product_dimension AS (

    SELECT
        product_key,
        product_id,
        valid_from,
        valid_to,
        is_deleted,

        ROW_NUMBER() OVER (
            PARTITION BY product_id
            ORDER BY valid_from, product_key
        ) AS version_number

    FROM {{ ref('dim_product') }}

    WHERE is_unknown = FALSE

),

channel_dimension AS (

    SELECT
        channel_key,
        channel_code

    FROM {{ ref('dim_channel') }}

    WHERE channel_key <> -1

),

date_dimension AS (

    SELECT
        date_key,
        full_date

    FROM {{ ref('dim_date') }}

    WHERE is_unknown = FALSE

),

enriched_events AS (

    SELECT

        {{ generate_surrogate_key(
            'FACT_CLICKSTREAM',
            ['e.event_id']
        ) }} AS clickstream_key,

        e.event_id,
        e.session_id,

        COALESCE(
            c.customer_key, -1
        )::NUMBER(38,0) AS customer_key,

        COALESCE(
            p.product_key, -1
        )::NUMBER(38,0) AS product_key,

        COALESCE(
            ch.channel_key, -1
        )::NUMBER(38,0) AS channel_key,

        -1::NUMBER(38,0) AS promotion_key,

        COALESCE(
            d.date_key, -1
        )::NUMBER(38,0) AS date_key,

        e.customer_id,
        e.product_id,

        e.event_type,
        e.event_timestamp,
        e.event_date,

        e.page_url,
        e.device_type,
        e.referrer,

        NULL::VARCHAR AS utm_source,
        NULL::VARCHAR AS utm_medium,
        NULL::VARCHAR AS utm_campaign,

        e.event_type = 'page_view'
            AS is_page_view,

        e.event_type = 'product_view'
            AS is_product_view,

        e.event_type = 'add_to_cart'
            AS is_add_to_cart,

        e.event_type = 'checkout_started'
            AS is_checkout_started,

        e.event_type = 'purchase'
            AS is_purchase,

        e.event_type = 'remove_from_cart'
            AS is_remove_from_cart,

        1::NUMBER(38,0) AS event_count,

        CASE
            WHEN c.customer_key IS NULL
                THEN 'UNKNOWN'

            WHEN e.event_timestamp < c.valid_from
                THEN 'INFERRED_INITIAL_VERSION'

            ELSE 'OBSERVED_TEMPORAL_MATCH'
        END AS customer_mapping_status,

        CASE
            WHEN e.product_id IS NULL
                THEN 'NOT_APPLICABLE'

            WHEN p.product_key IS NULL
                THEN 'UNKNOWN'

            WHEN e.event_timestamp < p.valid_from
                THEN 'INFERRED_INITIAL_VERSION'

            ELSE 'OBSERVED_TEMPORAL_MATCH'
        END AS product_mapping_status,

        CASE
            WHEN ch.channel_key IS NULL
                THEN 'UNKNOWN'

            ELSE 'REFERRER_MATCH'
        END AS channel_mapping_status,

        COALESCE(
            e.event_timestamp < c.valid_from,
            FALSE
        ) AS is_customer_history_inferred,

        COALESCE(
            e.event_timestamp < p.valid_from,
            FALSE
        ) AS is_product_history_inferred,

        e.ingested_at,
        e.source_system,
        e.batch_id

    FROM clickstream e

    LEFT JOIN customer_dimension c

        ON e.customer_id = c.customer_id
        AND c.is_deleted = FALSE

        AND (

            (
                e.event_timestamp >= c.valid_from

                AND (
                    e.event_timestamp < c.valid_to
                    OR c.valid_to IS NULL
                )
            )

            OR

            (
                c.version_number = 1
                AND e.event_timestamp >= c.created_at
                AND e.event_timestamp < c.valid_from
            )

        )

    LEFT JOIN product_dimension p

        ON e.product_id = p.product_id
        AND p.is_deleted = FALSE

        AND (

            (
                e.event_timestamp >= p.valid_from

                AND (
                    e.event_timestamp < p.valid_to
                    OR p.valid_to IS NULL
                )
            )

            OR

            (
                p.version_number = 1
                AND e.event_timestamp < p.valid_from
            )

        )

    LEFT JOIN channel_dimension ch
        ON e.channel_code = ch.channel_code

    LEFT JOIN date_dimension d
        ON e.event_date = d.full_date

),

candidate_facts AS (

    SELECT *
    FROM enriched_events

)

{% if is_incremental() %}

, existing_facts AS (

    SELECT
        clickstream_key,
        event_id,
        session_id,
        customer_key,
        product_key,
        channel_key,
        promotion_key,
        date_key,
        customer_id,
        product_id,
        event_type,
        event_timestamp,
        event_date,
        page_url,
        device_type,
        referrer,
        utm_source,
        utm_medium,
        utm_campaign,
        is_page_view,
        is_product_view,
        is_add_to_cart,
        is_checkout_started,
        is_purchase,
        is_remove_from_cart,
        event_count,
        customer_mapping_status,
        product_mapping_status,
        channel_mapping_status,
        is_customer_history_inferred,
        is_product_history_inferred,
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
