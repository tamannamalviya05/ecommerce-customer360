SELECT DISTINCT
    TRIM(s.campaign_id::VARCHAR) AS campaign_id

FROM {{ ref('stg_ad_spend') }} s

LEFT JOIN {{ ref('dim_promotion') }} p
    ON TRIM(s.campaign_id::VARCHAR) = p.campaign_id

WHERE s.campaign_id IS NOT NULL
  AND TRIM(s.campaign_id::VARCHAR) <> ''
  AND p.promotion_key IS NULL
