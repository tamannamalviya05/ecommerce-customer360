SELECT f.event_id

FROM {{ ref('fact_clickstream') }} f

LEFT JOIN {{ ref('dim_date') }} d
    ON f.date_key = d.date_key

WHERE f.event_date IS DISTINCT FROM
      TO_DATE(CONVERT_TIMEZONE('UTC', f.event_timestamp))

   OR f.date_key = -1

   OR d.full_date IS DISTINCT FROM f.event_date
