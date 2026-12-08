{{ config(
    materialized='view',
    schema='staging',
    alias='stg_vendor_catalog'
) }}

WITH extracted AS (

    SELECT

        {{ extract_vendor_catalog_fields() }},

        _INGESTED_AT AS ingested_at,
        _SOURCE_SYSTEM AS source_system,
        _BATCH_ID AS batch_id,
        _REPLAY_BATCH_ID AS replay_batch_id

    FROM {{ ref('int_effective_vendor_catalog') }}

),

validated AS (

    SELECT
        *,
        {{ validate_vendor_catalog() }}
            AS validation_rule

    FROM extracted

),

valid_records AS (

    SELECT *
    FROM validated

    WHERE validation_rule IS NULL

),

deduplicated AS (

    SELECT *
    FROM valid_records

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY product_id, batch_id
        ORDER BY
            updated_at DESC NULLS LAST,
            ingested_at DESC NULLS LAST
    ) = 1

)

SELECT
    product_id,
    sku,
    product_name,
    vendor_id,
    brand,
    category,
    currency,
    list_price::NUMBER(18, 2) AS list_price,
    stock_quantity::NUMBER(38, 0) AS stock_quantity,
    updated_at,
    ingested_at,
    source_system,
    batch_id,
    replay_batch_id

FROM deduplicated
