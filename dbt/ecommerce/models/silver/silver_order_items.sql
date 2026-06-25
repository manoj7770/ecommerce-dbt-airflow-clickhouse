{{ config(
    materialized='incremental',
    unique_key=['order_id','order_item_id'],
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY order_id,order_item_id
ORDER BY shipping_limit_date
) rn

FROM bronze.order_items

)

SELECT
order_id,
toUInt32(order_item_id) AS order_item_id,
product_id,
seller_id,
shipping_limit_date,
toFloat64(price) AS price,
toFloat64(freight_value) AS freight_value

FROM cte

WHERE rn=1

{% if is_incremental() %}
AND (order_id,order_item_id) NOT IN (
SELECT order_id,order_item_id
FROM {{ this }}
)
{% endif %}