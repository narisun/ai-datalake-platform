-- Order lines (OpportunityLineItem). Discount is a percentage; TotalPrice is after it.
with typed as (
    select
        trim(id) as order_line_id,
        {{ sf_text('opportunityid') }} as opportunity_id,
        {{ sf_text('product2id') }} as product_id,
        try_cast(nullif(trim(quantity), '') as integer) as quantity,
        {{ sf_money('unitprice') }} as unit_price,
        coalesce(try_cast(nullif(trim(discount), '') as decimal(5, 2)), cast(0 as decimal(5, 2))) as discount_pct,
        {{ sf_money('totalprice') }} as total_price,
        coalesce(try_cast(nullif(trim(returned_quantity_c), '') as integer), 0) as returned_quantity,
        {{ sf_text('return_type_c') }} as return_type,
        {{ sf_text('return_reason_c') }} as return_reason,
        coalesce({{ sf_money('refunded_amount_c') }}, cast(0 as decimal(18, 2))) as refunded_amount,
        quantity as quantity_text,
        unitprice as unit_price_text,
        totalprice as total_price_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_opportunity_line_item') }}
    where nullif(trim(id), '') is not null
)

select
    order_line_id,
    opportunity_id,
    product_id,
    quantity,
    unit_price,
    discount_pct,
    total_price,
    returned_quantity,
    return_type,
    return_reason,
    refunded_amount,
    case
        when opportunity_id is null then 'opportunity id is missing'
        when product_id is null then 'product id is missing'
        when quantity is null
            then 'quantity is not a whole number: ' || coalesce(quantity_text, '(empty)')
        when unit_price is null
            then 'unit price is not a number: ' || coalesce(unit_price_text, '(empty)')
        when total_price is null
            then 'total price is not a number: ' || coalesce(total_price_text, '(empty)')
    end as reject_reason,
    source_file,
    loaded_at
from typed
