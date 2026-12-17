
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_item_id',
    schema='silver',
    alias='fact_order',
    on_schema_change='sync_all_columns'
) }}

WITH orders AS (

    SELECT
        order_id,
        customer_id,
        order_status,
        created_at AS order_created_at,
        updated_at AS order_updated_at

    FROM {{ ref('stg_orders') }}

),

order_items AS (

    SELECT
        order_item_id,
        order_id,
        product_id,
        quantity,
        unit_price,
        discount_amount,
        tax_amount,
        shipping_amount,
        line_total,
        created_at AS item_created_at,
        updated_at AS item_updated_at

    FROM {{ ref('stg_order_items') }}

),

order_details AS (

    SELECT
        i.order_item_id,
        i.order_id,
        o.customer_id,
        i.product_id,
        o.order_status,

        o.order_created_at,
        o.order_updated_at,
        i.item_created_at,
        i.item_updated_at,

        i.quantity,
        i.unit_price,
        COALESCE(i.discount_amount, 0) AS discount_amount,
        COALESCE(i.tax_amount, 0) AS tax_amount,
        COALESCE(i.shipping_amount, 0) AS shipping_amount,
        i.line_total

    FROM order_items i

    INNER JOIN orders o
        ON i.order_id = o.order_id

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

date_dimension AS (

    SELECT
        date_key,
        full_date

    FROM {{ ref('dim_date') }}

    WHERE is_unknown = FALSE

),

enriched_orders AS (

    SELECT
        {{ generate_surrogate_key(
            'FACT_ORDER',
            ['o.order_item_id']
        ) }} AS order_key,

        o.order_item_id,
        o.order_id,

        COALESCE(c.customer_key, -1)::NUMBER(38,0)
            AS customer_key,

        COALESCE(p.product_key, -1)::NUMBER(38,0)
            AS product_key,

        COALESCE(d.date_key, -1)::NUMBER(38,0)
            AS date_key,

        -1::NUMBER(38,0) AS channel_key,
        -1::NUMBER(38,0) AS promotion_key,

        CASE
            WHEN c.customer_key IS NULL
                THEN 'UNKNOWN'
            WHEN o.order_created_at < c.valid_from
                THEN 'INFERRED_INITIAL_VERSION'
            ELSE 'OBSERVED_TEMPORAL_MATCH'
        END AS customer_mapping_status,

        CASE
            WHEN p.product_key IS NULL
                THEN 'UNKNOWN'
            WHEN o.order_created_at < p.valid_from
                THEN 'INFERRED_INITIAL_VERSION'
            ELSE 'OBSERVED_TEMPORAL_MATCH'
        END AS product_mapping_status,

        COALESCE(
            o.order_created_at < c.valid_from,
            FALSE
        ) AS is_customer_history_inferred,

        COALESCE(
            o.order_created_at < p.valid_from,
            FALSE
        ) AS is_product_history_inferred,

        o.customer_id,
        o.product_id,

        o.order_status,

        o.order_created_at,
        o.order_updated_at,
        o.item_created_at,
        o.item_updated_at,

        o.quantity,
        o.unit_price,

        (o.quantity * o.unit_price)::NUMBER(38,2)
            AS gross_amount,

        o.discount_amount,
        o.tax_amount,
        o.shipping_amount,

        (
            o.quantity * o.unit_price
            - o.discount_amount
        )::NUMBER(38,2) AS net_amount,

        o.line_total

    FROM order_details o

    LEFT JOIN customer_dimension c
        ON o.customer_id = c.customer_id
        AND c.is_deleted = FALSE

        AND (
            (
                o.order_created_at >= c.valid_from
                AND (
                    o.order_created_at < c.valid_to
                    OR c.valid_to IS NULL
                )
            )
            OR
            (
                c.version_number = 1
                AND o.order_created_at >= c.created_at
                AND o.order_created_at < c.valid_from
            )
        )

    LEFT JOIN product_dimension p
        ON o.product_id = p.product_id
        AND p.is_deleted = FALSE

        AND (
            (
                o.order_created_at >= p.valid_from
                AND (
                    o.order_created_at < p.valid_to
                    OR p.valid_to IS NULL
                )
            )
            OR
            (
                p.version_number = 1
                AND o.order_created_at < p.valid_from
            )
        )

    LEFT JOIN date_dimension d
        ON TO_DATE(
            CONVERT_TIMEZONE('UTC', o.order_created_at)
        ) = d.full_date

),

candidate_facts AS (

    SELECT *
    FROM enriched_orders

)

{% if is_incremental() %}

, existing_facts AS (

    SELECT
        order_key,
        order_item_id,
        order_id,
        customer_key,
        product_key,
        date_key,
        channel_key,
        promotion_key,
        customer_mapping_status,
        product_mapping_status,
        is_customer_history_inferred,
        is_product_history_inferred,
        customer_id,
        product_id,
        order_status,
        order_created_at,
        order_updated_at,
        item_created_at,
        item_updated_at,
        quantity,
        unit_price,
        gross_amount,
        discount_amount,
        tax_amount,
        shipping_amount,
        net_amount,
        line_total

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
