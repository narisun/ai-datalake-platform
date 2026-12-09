-- Products (Product2), from the latest export.
with typed as (
    select
        trim(id) as product_id,
        {{ sf_text('name') }} as product_name,
        {{ sf_text('productcode') }} as product_code,
        {{ sf_text('family') }} as family,
        {{ sf_text('category_c') }} as category,
        {{ sf_text('material_c') }} as material,
        {{ sf_money('list_price_c') }} as list_price,
        {{ sf_money('standard_cost_c') }} as standard_cost,
        {{ sf_flag('isactive') }} as is_active,
        list_price_c as list_price_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_product') }}
    where nullif(trim(id), '') is not null
)

select
    product_id,
    product_name,
    product_code,
    family,
    category,
    material,
    list_price,
    standard_cost,
    is_active,
    case
        when product_name is null then 'name is missing'
        when family is null then 'family is missing'
        when list_price is null and list_price_text is not null
            then 'list price is not a number: ' || list_price_text
    end as reject_reason,
    source_file,
    loaded_at
from typed
