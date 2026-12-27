-- Grain: one row per date, branch and category

SELECT
    s.sale_date,
    s.branch_id,
    b.branch_name,
    p.category,
    SUM(s.line_revenue)::NUMERIC(18,2) AS total_revenue

FROM {{ ref('stg_sales') }} s

JOIN {{ ref('stg_branches') }} b
    ON s.branch_id = b.branch_id

JOIN {{ ref('stg_products') }} p
    ON s.product_id = p.product_id

WHERE s.order_status = 'completed'

GROUP BY
    s.sale_date,
    s.branch_id,
    b.branch_name,
    p.category