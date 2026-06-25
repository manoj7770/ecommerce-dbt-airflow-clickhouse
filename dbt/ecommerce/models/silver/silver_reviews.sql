{{ config(
    materialized='incremental',
    unique_key='review_id',
    schema='silver'
) }}

WITH cte AS (

SELECT *,
ROW_NUMBER() OVER (
PARTITION BY review_id
ORDER BY review_creation_date
) rn

FROM bronze.reviews

)

SELECT
review_id,
order_id,
toUInt32(review_score) AS review_score,
review_comment_title,
review_comment_message,
review_creation_date,
review_answer_timestamp

FROM cte

WHERE rn=1

{% if is_incremental() %}
AND review_id NOT IN (
SELECT review_id
FROM {{ this }}
)
{% endif %}