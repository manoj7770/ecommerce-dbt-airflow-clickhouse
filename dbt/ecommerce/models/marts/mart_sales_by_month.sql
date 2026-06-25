{{ config(
    materialized='incremental'
) }}

SELECT
    toYear(parseDateTimeBestEffort(order_purchase_timestamp)) AS year,
    toMonth(parseDateTimeBestEffort(order_purchase_timestamp)) AS month,
    count(DISTINCT order_id) AS total_orders,
    round(sum(price),2) AS revenue

FROM {{ ref('fact_orders') }}

GROUP BY year, month

ORDER BY year, month