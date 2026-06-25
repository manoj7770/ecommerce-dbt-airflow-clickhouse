{{ config(
    materialized='incremental'
) }}

SELECT
    seller_id,
    count(*) AS total_sales,
    round(sum(price),2) AS revenue

FROM {{ ref('fact_orders') }}

GROUP BY seller_id

ORDER BY revenue DESC

LIMIT 20