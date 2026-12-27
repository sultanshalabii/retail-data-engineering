-- Grain: one row per business date and branch

SELECT
    s.sale_date,
    s.branch_id,
    b.branch_name,
    SUM(s.line_revenue)::NUMERIC(18,2) AS total_revenue,
    SUM(s.quantity) AS units_sold

FROM {{ ref('stg_sales') }} s

JOIN {{ ref('stg_branches') }} b
    ON s.branch_id = b.branch_id

WHERE s.order_status = 'completed'

GROUP BY
    s.sale_date,
    s.branch_id,
    b.branch_name