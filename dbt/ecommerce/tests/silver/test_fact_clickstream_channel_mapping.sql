SELECT
    f.event_id,
    f.referrer,
    f.channel_key,
    c.channel_code

FROM {{ ref('fact_clickstream') }} f

LEFT JOIN {{ ref('dim_channel') }} c
    ON LOWER(TRIM(f.referrer)) = c.channel_code
    AND c.channel_key <> -1

WHERE f.channel_key IS DISTINCT FROM
      COALESCE(c.channel_key, -1)

   OR f.channel_mapping_status IS DISTINCT FROM
      CASE
          WHEN c.channel_key IS NULL THEN 'UNKNOWN'
          ELSE 'REFERRER_MATCH'
      END
