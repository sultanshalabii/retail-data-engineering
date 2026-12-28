SELECT
    sale_line_id,
    quantity,
    unit_price,
    order_status,
    line_revenue
FROM {{ ref('stg_sales') }}
WHERE quantity IS NULL
   OR unit_price IS NULL
   OR quantity <= 0
   OR unit_price < 0
   OR order_status IS NULL
   OR order_status NOT IN ('completed', 'cancelled')
   OR (
       order_status = 'completed'
       AND line_revenue IS DISTINCT FROM quantity * unit_price
   )
   OR (
       order_status = 'cancelled'
       AND line_revenue IS DISTINCT FROM 0
   )