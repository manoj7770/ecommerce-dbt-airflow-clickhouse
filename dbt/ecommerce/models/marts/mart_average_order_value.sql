{{ config(
    materialized='incremental'
) }}

SELECT
    round(avg(price),2) AS avg_order_value
FROM {{ ref('fact_orders') }}