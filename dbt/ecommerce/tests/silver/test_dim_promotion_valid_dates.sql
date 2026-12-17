SELECT *
FROM {{ ref('dim_promotion') }}
WHERE NOT is_unknown
  AND (
      valid_from IS NULL
      OR observed_end_date IS NULL
      OR observed_end_date < valid_from
      OR (
          valid_to IS NOT NULL
          AND valid_to <= valid_from
      )
  )
