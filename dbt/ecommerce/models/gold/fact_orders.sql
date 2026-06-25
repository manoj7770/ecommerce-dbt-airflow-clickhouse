{{ config(
    materialized='incremental',
    unique_key='order_id'
) }}

SELECT
    o.order_id,
    o.customer_id,
    oi.product_id,
    oi.seller_id,
    oi.price,
    oi.freight_value,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_delivered_customer_date

FROM {{ ref('silver_orders') }} o

LEFT JOIN {{ ref('silver_order_items') }} oi
ON o.order_id = oi.order_id

{% if is_incremental() %}
WHERE o.order_id NOT IN (
    SELECT order_id FROM {{ this }}
)
{% endif %}