
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='customer_id',
    schema='silver',
    alias='dim_customer',
    on_schema_change='sync_all_columns'
) }}

WITH source_events AS (

    SELECT
        customer_id::NUMBER(38,0) AS customer_id,
        first_name::VARCHAR AS first_name,
        last_name::VARCHAR AS last_name,
        TRIM(CONCAT(first_name, ' ', last_name))::VARCHAR AS full_name,
        LOWER(TRIM(email))::VARCHAR AS email,
        city::VARCHAR AS city,
        country::VARCHAR AS country,
        created_at::TIMESTAMP_TZ AS created_at,
        updated_at::TIMESTAMP_TZ AS updated_at,
        source_system::VARCHAR AS source_system,
        cdc_operation,
        is_deleted::BOOLEAN AS is_deleted,
        source_ts_ns,
        ingested_at,
        batch_id::VARCHAR AS source_event_id,
        kafka_partition,
        kafka_offset,

        TO_TIMESTAMP_TZ(
            source_ts_ns::NUMBER(38,0), 9
        ) AS valid_from,

        SHA2(
            TO_JSON(
                ARRAY_CONSTRUCT(
                    first_name,
                    last_name,
                    TRIM(CONCAT(first_name, ' ', last_name)),
                    LOWER(TRIM(email)),
                    city,
                    country,
                    is_deleted
                )
            ),
            256
        ) AS record_hash

    FROM {{ ref('int_customer_cdc_history') }}

    WHERE customer_id IS NOT NULL
      AND customer_id > 0
      AND source_ts_ns IS NOT NULL
      AND batch_id IS NOT NULL
      AND cdc_operation IN ('c', 'u', 'r', 'd')

),

deduplicated_events AS (

    SELECT *
    FROM source_events

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY
            customer_id,
            source_ts_ns,
            record_hash
        ORDER BY
            kafka_partition ASC NULLS LAST,
            kafka_offset ASC NULLS LAST,
            ingested_at ASC NULLS LAST,
            source_event_id ASC
    ) = 1

),

ordered_events AS (

    SELECT
        *,
        LAG(record_hash) OVER (
            PARTITION BY customer_id
            ORDER BY
                source_ts_ns,
                kafka_partition ASC NULLS FIRST,
                kafka_offset ASC NULLS FIRST,
                ingested_at ASC NULLS FIRST,
                source_event_id ASC
        ) AS previous_record_hash

    FROM deduplicated_events

),

changed_events AS (

    SELECT *
    FROM ordered_events

    WHERE previous_record_hash IS NULL
       OR record_hash <> previous_record_hash

),

version_timeline AS (

    SELECT
        *,
        LEAD(valid_from) OVER (
            PARTITION BY customer_id
            ORDER BY
                source_ts_ns,
                kafka_partition ASC NULLS FIRST,
                kafka_offset ASC NULLS FIRST,
                ingested_at ASC NULLS FIRST,
                source_event_id ASC
        ) AS valid_to

    FROM changed_events

),

known_members AS (

    SELECT
        {{ generate_surrogate_key(
            'DIM_CUSTOMER_VERSION',
            ['customer_id', 'source_event_id']
        ) }} AS customer_key,

        customer_id,
        first_name,
        last_name,
        full_name,
        email,
        city,
        country,
        created_at,
        updated_at,
        source_system,
        CONVERT_TIMEZONE(
            'UTC',
            TO_TIMESTAMP_TZ(
                source_ts_ns::NUMBER(38,0), 9
            )
        )::TIMESTAMP_TZ AS valid_from,
        valid_to::TIMESTAMP_TZ AS valid_to,
        (valid_to IS NULL)::BOOLEAN AS is_current,
        is_deleted::BOOLEAN AS is_deleted,
        record_hash,
        source_event_id,
        FALSE::BOOLEAN AS is_unknown

    FROM version_timeline

),
 
unknown_member AS (

    SELECT
        -1::NUMBER(38,0) AS customer_key,
        -1::NUMBER(38,0) AS customer_id,
        NULL::VARCHAR AS first_name,
        NULL::VARCHAR AS last_name,
        NULL::VARCHAR AS full_name,
        NULL::VARCHAR AS email,
        NULL::VARCHAR AS city,
        NULL::VARCHAR AS country,
        NULL::TIMESTAMP_TZ AS created_at,
        NULL::TIMESTAMP_TZ AS updated_at,
        'SYSTEM'::VARCHAR AS source_system,
        '1900-01-01 00:00:00 +00:00'::TIMESTAMP_TZ AS valid_from,
        NULL::TIMESTAMP_TZ AS valid_to,
        TRUE::BOOLEAN AS is_current,
        FALSE::BOOLEAN AS is_deleted,
        NULL::VARCHAR AS record_hash,
        'UNKNOWN'::VARCHAR AS source_event_id,
        TRUE::BOOLEAN AS is_unknown

),

candidate_members AS (

    SELECT * FROM known_members

    UNION ALL

    SELECT * FROM unknown_member

)

{% if is_incremental() %}

, existing_members AS (

    SELECT
        customer_key,
        customer_id,
        first_name,
        last_name,
        full_name,
        email,
        city,
        country,
        created_at,
        updated_at,
        source_system,
        valid_from,
        valid_to,
        is_current,
        is_deleted,
        record_hash,
        source_event_id,
        is_unknown

    FROM {{ this }}

),

new_or_modified_versions AS (

    SELECT * FROM candidate_members

    EXCEPT

    SELECT * FROM existing_members

),

removed_or_modified_versions AS (

    SELECT * FROM existing_members

    EXCEPT

    SELECT * FROM candidate_members

),

affected_customers AS (

    SELECT DISTINCT customer_id
    FROM new_or_modified_versions

    UNION

    SELECT DISTINCT customer_id
    FROM removed_or_modified_versions

)

SELECT c.*

FROM candidate_members c

INNER JOIN affected_customers a
    ON c.customer_id = a.customer_id

{% else %}

SELECT *
FROM candidate_members

{% endif %}
