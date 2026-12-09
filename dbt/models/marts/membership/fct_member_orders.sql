-- One row per order: what kind of basket it was, and how it was fulfilled.
with lines as (
    select
        l.order_id,
        sum(case when p.family in ('Medical IDs', 'Accessories') then l.net_amount else 0 end)
            as product_amount,
        sum(case when p.family in ('Medical IDs', 'Accessories') then l.quantity else 0 end)
            as product_units,
        max(case when p.category = 'Annual plan' then 1 else 0 end) as has_plan,
        max(case when p.family = 'Medical IDs' then 1 else 0 end) as has_id
    from {{ ref('member_order_line') }} as l
    inner join {{ ref('product') }} as p
        on l.product_id = p.product_id
    group by l.order_id
)

select
    o.order_id,
    o.member_id,
    o.campaign_id,
    o.ordered_at,
    o.order_type,
    o.sales_channel,
    case
        when li.has_id = 1 and li.has_plan = 1 then 'Mixed'
        when li.has_plan = 1 then 'Plan only'
        when li.product_units > 0 then 'Product only'
        else 'Services only'
    end as basket,
    o.amount,
    cast(coalesce(li.product_amount, 0) as decimal(18, 2)) as product_amount,
    cast(coalesce(li.product_units, 0) as integer) as product_units,
    o.promised_on,
    o.shipped_on,
    o.delivered_on,
    -- On time in full: delivered by the promised date with nothing backordered. Null for
    -- an order with nothing to ship, or not yet due.
    case
        when o.promised_on is null or o.promised_on >= current_date then null
        when o.delivered_on <= o.promised_on and not o.is_backordered then 1
        else 0
    end as on_time_in_full,
    case when o.engraving_review_reason is not null then 1 when li.has_id = 1 then 0 end
        as engraving_held,
    o.engraving_review_reason,
    cast(date_diff('day', cast(o.ordered_at as date), o.shipped_on) as integer) as days_to_ship
from {{ ref('member_order') }} as o
left join lines as li
    on o.order_id = li.order_id
