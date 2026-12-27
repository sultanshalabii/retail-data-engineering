-- Grain: one row per unique valid sales line

WITH cleaned AS (

    SELECT
        NULLIF(TRIM(sale_line_id), '') AS sale_line_id,
        NULLIF(TRIM(order_id), '') AS order_id,

        -- Standardize valid source dates
        CASE
            WHEN TRIM(sale_date) = TO_CHAR(
                _processing_date, 'YYYY-MM-DD'
            )
            OR TRIM(sale_date) = TO_CHAR(
                _processing_date, 'DD/MM/YYYY'
            )
            THEN _processing_date
            ELSE NULL
        END AS sale_date,

        NULLIF(TRIM(branch_id), '') AS branch_id,
        NULLIF(TRIM(product_id), '') AS product_id,

        -- Safely convert quantity to integer
        CASE
            WHEN TRIM(quantity) ~ '^-?[0-9]{1,9}$'
            THEN TRIM(quantity)::INTEGER
            ELSE NULL
        END AS quantity,

        -- Safely convert unit price to numeric
        CASE
            WHEN TRIM(unit_price)
                ~ '^-?[0-9]{1,10}([.][0-9]{1,2})?$'
            THEN TRIM(unit_price)::NUMERIC(12,2)
            ELSE NULL
        END AS unit_price,

        LOWER(TRIM(order_status)) AS order_status,

        _run_id,
        _ingested_at

    FROM {{ source('raw', 'sales') }}

),

deduplicated AS (

    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY sale_line_id
            ORDER BY _ingested_at DESC, _run_id DESC
        ) AS row_num

    FROM cleaned

),

validated AS (

    SELECT
        s.sale_line_id,
        s.order_id,
        s.sale_date,
        s.branch_id,
        s.product_id,
        s.quantity,
        s.unit_price,
        s.order_status,
        s._run_id

    FROM deduplicated s

    WHERE s.row_num = 1

      -- Required fields
      AND s.sale_line_id IS NOT NULL
      AND s.order_id IS NOT NULL
      AND s.sale_date IS NOT NULL
      AND s.branch_id IS NOT NULL
      AND s.product_id IS NOT NULL
      AND s.quantity IS NOT NULL
      AND s.unit_price IS NOT NULL

      -- Business rules
      AND s.quantity > 0
      AND s.unit_price >= 0
      AND s.order_status IN ('completed', 'cancelled')

      -- Reference validation
      AND EXISTS (
          SELECT 1
          FROM {{ ref('stg_branches') }} b
          WHERE b.branch_id = s.branch_id
      )

      AND EXISTS (
          SELECT 1
          FROM {{ ref('stg_products') }} p
          WHERE p.product_id = s.product_id
      )

)

SELECT
    sale_line_id,
    order_id,
    sale_date,
    branch_id,
    product_id,
    quantity,
    unit_price,
    order_status,

    -- Calculate sales-line revenue
    CASE
        WHEN order_status = 'completed'
        THEN (quantity * unit_price)::NUMERIC(18,2)
        ELSE 0::NUMERIC(18,2)
    END AS line_revenue,

    _run_id

FROM validated