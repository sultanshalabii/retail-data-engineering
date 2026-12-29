-- Grain: one row per branch

WITH cleaned AS (

    SELECT
        NULLIF(TRIM(branch_id), '') AS branch_id,
        NULLIF(TRIM(branch_name), '') AS branch_name,
        NULLIF(TRIM(city), '') AS city

    FROM {{ source('raw', 'branches') }}

)

SELECT DISTINCT
    branch_id,
    branch_name,
    city

FROM cleaned

WHERE branch_id IS NOT NULL
  AND branch_name IS NOT NULL
  AND city IS NOT NULL