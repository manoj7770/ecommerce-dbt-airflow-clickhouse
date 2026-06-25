{{ config(
    materialized='incremental',
    unique_key='seller_id',
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY seller_id
ORDER BY seller_id
) rn

FROM bronze.sellers

)

SELECT
seller_id,
seller_zip_code_prefix,
seller_city,
seller_state

FROM cte

WHERE rn=1

{% if is_incremental() %}
AND seller_id NOT IN (
SELECT seller_id
FROM {{ this }}
)
{% endif %}