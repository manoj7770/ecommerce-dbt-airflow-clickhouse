{{ config(
    materialized='incremental',
    unique_key='order_id',
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY order_id
ORDER BY order_purchase_timestamp
) rn

FROM bronze.orders

)

SELECT
order_id,
customer_id,
order_status,
order_purchase_timestamp,
order_approved_at,
order_delivered_carrier_date,
order_delivered_customer_date,
order_estimated_delivery_date

FROM cte

WHERE rn = 1

{% if is_incremental() %}
AND order_id NOT IN (
SELECT order_id
FROM {{ this }}
)
{% endif %}