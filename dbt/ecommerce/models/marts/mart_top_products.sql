{{ config(
    materialized='incremental'
) }}

SELECT
    product_id,
    count(*) AS total_sales,
    round(sum(price),2) AS revenue

FROM {{ ref('fact_orders') }}

GROUP BY product_id

ORDER BY revenue DESC

LIMIT 20