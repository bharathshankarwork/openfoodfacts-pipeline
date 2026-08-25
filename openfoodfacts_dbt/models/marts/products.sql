select
    p.code,
    p.lc,
    p.fetched_at,
    p.product_name,
    p.ingredients_text,
    p.sugars_100g,
    p.categories_tags,
    p.allergens,
    p.allergens_tags,
    p.countries_tags,
    e.category
from {{ ref('stg_products') }} p
left join {{ ref('stg_category_enrichment') }} e on p.code = e.code