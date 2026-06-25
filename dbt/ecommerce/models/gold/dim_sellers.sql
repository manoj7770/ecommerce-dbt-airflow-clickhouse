{{ config(
    materialized='incremental',
    unique_key='seller_id'
) }}

SELECT
    seller_id,
    seller_city,
    seller_state

FROM {{ ref('silver_sellers') }}

{% if is_incremental() %}
WHERE seller_id NOT IN (
    SELECT seller_id FROM {{ this }}
)
{% endif %}