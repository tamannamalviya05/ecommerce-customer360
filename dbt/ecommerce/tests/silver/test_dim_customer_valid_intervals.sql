
SELECT *

FROM {{ ref('dim_customer') }}

WHERE is_unknown = FALSE

AND (
       valid_from IS NULL

    OR (is_current AND valid_to IS NOT NULL)

    OR (NOT is_current AND valid_to IS NULL)

    OR (valid_to IS NOT NULL AND valid_to <= valid_from)
)
