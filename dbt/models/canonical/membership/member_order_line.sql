-- The lines of orders only (not of lost opportunities). Net amount is after discount.
select
    l.order_line_id,
    l.opportunity_id as order_id,
    l.product_id,
    l.quantity,
    l.unit_price,
    l.discount_pct,
    l.total_price as net_amount,
    l.returned_quantity,
    l.return_type,
    l.return_reason,
    l.refunded_amount
from {{ ref('stg_sf_opportunity_line_items') }} as l
inner join {{ ref('member_order') }} as o
    on l.opportunity_id = o.order_id
where l.reject_reason is null
