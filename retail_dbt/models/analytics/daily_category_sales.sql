-- Grain: one row per business date and category

SELECT
    s.sale_date,
    p.category,
    SUM(s.line_revenue)::NUMERIC(18,2) AS total_revenue

FROM {{ ref('stg_sales') }} s

JOIN {{ ref('stg_products') }} p
    ON s.product_id = p.product_id

WHERE s.order_status = 'completed'

GROUP BY
    s.sale_date,
    p.category