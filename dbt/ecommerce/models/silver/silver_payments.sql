{{ config(
    materialized='incremental',
    unique_key=['order_id','payment_sequential'],
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY order_id,payment_sequential
ORDER BY payment_sequential
) rn

FROM bronze.payments

)

SELECT
order_id,
toUInt32(payment_sequential) AS payment_sequential,
payment_type,
toUInt32(payment_installments) AS payment_installments,
toFloat64(payment_value) AS payment_value

FROM cte

WHERE rn=1

{% if is_incremental() %}
AND (order_id,payment_sequential) NOT IN (
SELECT order_id,payment_sequential
FROM {{ this }}
)
{% endif %}