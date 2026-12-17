
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='product_id',
    schema='silver',
    alias='dim_product',
    on_schema_change='sync_all_columns'
) }}

WITH source_products AS (

    SELECT
        product_id::NUMBER(38,0) AS product_id,
        TRIM(sku)::VARCHAR AS sku,
        TRIM(product_name)::VARCHAR AS product_name,
        TRIM(vendor_id)::VARCHAR AS vendor_id,
        TRIM(brand)::VARCHAR AS brand,
        TRIM(category)::VARCHAR AS category,
        UPPER(TRIM(currency))::VARCHAR AS currency,
        list_price::NUMBER(18,2) AS list_price,
        updated_at::TIMESTAMP_TZ AS updated_at,
        ingested_at,
        batch_id,
        source_system::VARCHAR AS source_system

    FROM {{ ref('stg_vendor_catalog') }}

    WHERE product_id > 0
      AND updated_at IS NOT NULL

),

deduplicated AS (

    SELECT *

    FROM source_products

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY product_id, updated_at
        ORDER BY
            ingested_at DESC NULLS LAST,
            batch_id DESC
    ) = 1

),

hashed AS (

    SELECT
        *,
        SHA2(
            TO_JSON(
                ARRAY_CONSTRUCT(
                    sku,
                    product_name,
                    vendor_id,
                    brand,
                    category,
                    currency,
                    list_price
                )
            ),
            256
        ) AS record_hash

    FROM deduplicated

),

previous_versions AS (

    SELECT
        *,
        LAG(record_hash) OVER (
            PARTITION BY product_id
            ORDER BY updated_at
        ) AS previous_hash

    FROM hashed

),

changed_versions AS (

    SELECT *

    FROM previous_versions

    WHERE previous_hash IS NULL
       OR record_hash <> previous_hash

),

version_intervals AS (

    SELECT
        *,
        updated_at AS valid_from,

        LEAD(updated_at) OVER (
            PARTITION BY product_id
            ORDER BY updated_at
        ) AS valid_to

    FROM changed_versions

),

known_members AS (

    SELECT
        {{ generate_surrogate_key(
            'DIM_PRODUCT',
            [
                'product_id',
                "TO_VARCHAR(CONVERT_TIMEZONE('UTC', valid_from), 'YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM')"
            ]
        ) }} AS product_key,

        product_id,
        sku,
        product_name,
        vendor_id,
        brand,
        category,
        currency,
        list_price,
        updated_at,
        source_system,
        valid_from,
        valid_to,

        (valid_to IS NULL)::BOOLEAN AS is_current,

        FALSE::BOOLEAN AS is_deleted,
        record_hash,
        FALSE::BOOLEAN AS is_unknown

    FROM version_intervals

),

unknown_member AS (

    SELECT
        -1::NUMBER(38,0) AS product_key,
        -1::NUMBER(38,0) AS product_id,
        'UNKNOWN'::VARCHAR AS sku,
        'Unknown'::VARCHAR AS product_name,
        'Unknown'::VARCHAR AS vendor_id,
        'Unknown'::VARCHAR AS brand,
        'Unknown'::VARCHAR AS category,
        NULL::VARCHAR AS currency,
        NULL::NUMBER(18,2) AS list_price,
        NULL::TIMESTAMP_TZ AS updated_at,
        'SYSTEM'::VARCHAR AS source_system,

        '1900-01-01 00:00:00 +00:00'::TIMESTAMP_TZ
            AS valid_from,

        NULL::TIMESTAMP_TZ AS valid_to,
        TRUE::BOOLEAN AS is_current,
        FALSE::BOOLEAN AS is_deleted,
        NULL::VARCHAR AS record_hash,
        TRUE::BOOLEAN AS is_unknown

),

candidate_members AS (

    SELECT *
    FROM known_members

    UNION ALL

    SELECT *
    FROM unknown_member

)

{% if is_incremental() %}

, existing_members AS (

    SELECT
        product_key,
        product_id,
        sku,
        product_name,
        vendor_id,
        brand,
        category,
        currency,
        list_price,
        updated_at,
        source_system,
        valid_from,
        valid_to,
        is_current,
        is_deleted,
        record_hash,
        is_unknown

    FROM {{ this }}

),

new_or_modified_versions AS (

    SELECT *
    FROM candidate_members

    EXCEPT

    SELECT *
    FROM existing_members

),

removed_or_modified_versions AS (

    SELECT *
    FROM existing_members

    EXCEPT

    SELECT *
    FROM candidate_members

),

affected_products AS (

    SELECT DISTINCT product_id
    FROM new_or_modified_versions

    UNION

    SELECT DISTINCT product_id
    FROM removed_or_modified_versions

)

SELECT c.*

FROM candidate_members c

INNER JOIN affected_products a
    ON c.product_id = a.product_id

{% else %}

SELECT *
FROM candidate_members

{% endif %}
