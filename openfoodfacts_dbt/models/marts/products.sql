select
    code,
    lc,
    fetched_at,
    product_name,
    ingredients_text,
    sugars_100g,
    categories_tags,
    allergens,
    allergens_tags,
    countries_tags
from {{ ref('stg_products') }}