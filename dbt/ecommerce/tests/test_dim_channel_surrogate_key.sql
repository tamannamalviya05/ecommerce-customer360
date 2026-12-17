WITH expected_keys AS (

    SELECT
        channel_key,
        channel_code,

        CASE
            WHEN channel_code = 'unknown'
                THEN -1::NUMBER(38,0)

            ELSE {{ generate_surrogate_key(
                'DIM_CHANNEL',
                ['channel_code']
            ) }}

        END AS expected_channel_key

    FROM {{ ref('dim_channel') }}

)

SELECT *
FROM expected_keys

WHERE channel_key IS DISTINCT FROM expected_channel_key

   OR (
       channel_code <> 'unknown'
       AND channel_key <= 0
   )
