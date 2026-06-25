{{ config(
    materialized='incremental',
    unique_key='customer_id',
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY customer_id
ORDER BY customer_id
) rn

FROM bronze.customers

)

SELECT
customer_id,
customer_unique_id,
customer_zip_code_prefix,
customer_city,
customer_state

FROM cte

WHERE rn = 1

{% if is_incremental() %}
AND customer_id NOT IN (
SELECT customer_id
FROM {{ this }}
)
{% endif %}