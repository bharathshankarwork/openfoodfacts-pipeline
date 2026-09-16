{{ config(severity='warn') }}
select
    count(*) filter (where category is null) as null_count,
    count(*) as total_count
from {{ ref('products') }}
having count(*) filter (where category is null)::float / count(*) > 0.2