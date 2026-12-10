select
    product_id,
    product_name,
    product_code,
    family,
    category,
    material,
    list_price,
    standard_cost,
    is_active
from {{ ref('stg_sf_products') }}
where reject_reason is null
