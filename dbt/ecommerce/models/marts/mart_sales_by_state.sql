{{ config(
    materialized='incremental'
) }}

SELECT
    c.customer_state,
    count(DISTINCT f.order_id) AS total_orders,
    round(sum(f.price),2) AS revenue

FROM {{ ref('fact_orders') }} f

LEFT JOIN {{ ref('dim_customers') }} c
ON f.customer_id=c.customer_id

GROUP BY c.customer_state

ORDER BY revenue DESC