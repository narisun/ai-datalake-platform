select
    l.order_line_id,
    l.order_id,
    o.member_id,
    l.product_id,
    o.campaign_id,
    o.ordered_at,
    o.order_type,
    o.sales_channel,
    l.quantity,
    l.unit_price,
    l.discount_pct,
    cast(l.quantity * l.unit_price as decimal(18, 2)) as list_amount,
    cast(l.quantity * l.unit_price - l.net_amount as decimal(18, 2)) as discount_amount,
    l.net_amount,
    l.returned_quantity,
    l.return_type,
    l.return_reason,
    l.refunded_amount,
    cast(l.quantity * p.standard_cost as decimal(18, 2)) as cost_amount,
    -- A zero-price promotional item, such as the free ID that comes with a new plan.
    case when l.discount_pct >= 100 then 1 else 0 end as promotional
from {{ ref('member_order_line') }} as l
inner join {{ ref('member_order') }} as o
    on l.order_id = o.order_id
left join {{ ref('product') }} as p
    on l.product_id = p.product_id
