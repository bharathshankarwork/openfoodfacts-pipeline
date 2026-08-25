{{ config(materialized='incremental', unique_key='code') }}

select
    code,
    lc,
    fetched_at,
    raw_json->>'product_name' as product_name,
    raw_json->>'ingredients_text' as ingredients_text,
    (raw_json->'nutriments'->>'sugars_100g')::numeric as sugars_100g,
    raw_json->'categories_tags' as categories_tags,
    raw_json->>'allergens' as allergens,
    raw_json->'allergens_tags' as allergens_tags,
    raw_json->'countries_tags' as countries_tags
from {{ source('raw', 'products') }}

{% if is_incremental() %}
where fetched_at > (select max(fetched_at) from {{ this }})
{% endif %}