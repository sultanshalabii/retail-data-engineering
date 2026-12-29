-- Grain: one row per business date and branch

SELECT
    s.sale_date,
    s.branch_id,
    b.branch_name,

    COUNT(DISTINCT s.order_id) AS total_orders,

    COUNT(DISTINCT s.order_id)
        FILTER (
            WHERE s.order_status = 'cancelled'
        ) AS cancelled_orders,

    ROUND(
        100.0 *
        (
            COUNT(DISTINCT s.order_id)
            FILTER (
                WHERE s.order_status = 'cancelled'
            )
        )
        / NULLIF(COUNT(DISTINCT s.order_id), 0),
        2
    ) AS cancellation_rate

FROM {{ ref('stg_sales') }} s

JOIN {{ ref('stg_branches') }} b
    ON s.branch_id = b.branch_id

GROUP BY
    s.sale_date,
    s.branch_id,
    b.branch_name