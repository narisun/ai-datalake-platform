select
    product_id,
    product_name,
    family,
    category,
    material,
    product_code,
    list_price
from {{ ref('product') }}
