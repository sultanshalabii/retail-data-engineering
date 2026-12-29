-- Grain: one row per product

WITH cleaned AS (

    SELECT
        NULLIF(TRIM(product_id), '') AS product_id,
        NULLIF(TRIM(product_name), '') AS product_name,
        NULLIF(TRIM(category), '') AS category

    FROM {{ source('raw', 'products') }}

)

SELECT DISTINCT
    product_id,
    product_name,
    category

FROM cleaned

WHERE product_id IS NOT NULL
  AND product_name IS NOT NULL
  AND category IS NOT NULL