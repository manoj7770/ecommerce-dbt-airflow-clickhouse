{{ config(
    materialized='incremental',
    unique_key='product_id',
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY product_id
ORDER BY product_id
) rn

FROM bronze.products

)

SELECT
product_id,
product_category_name,
toUInt32(product_name_lenght) AS product_name_lenght,
toUInt32(product_description_lenght) AS product_description_lenght,
toUInt32(product_photos_qty) AS product_photos_qty,
toFloat64(product_weight_g) AS product_weight_g,
toFloat64(product_length_cm) AS product_length_cm,
toFloat64(product_height_cm) AS product_height_cm,
toFloat64(product_width_cm) AS product_width_cm

FROM cte

WHERE rn=1

{% if is_incremental() %}
AND product_id NOT IN (
SELECT product_id
FROM {{ this }}
)
{% endif %}