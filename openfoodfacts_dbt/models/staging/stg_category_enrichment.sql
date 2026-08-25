{{ config(materialized='incremental', unique_key='code') }}

select
    code,
    category,
    input_hash,
    model_name,
    prompt_version,
    created_at
from {{ source('raw', 'category_enrichment') }}

{% if is_incremental() %}
where created_at > (select max(created_at) from {{ this }})
{% endif %}