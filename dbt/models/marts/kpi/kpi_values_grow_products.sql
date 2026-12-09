-- Working table for the Grow KPIs about product sales: net sales and units, price, mix,
-- margin, returns, promotions, forecast and seasonality, calculated from events.
{% set as_of = kpi_as_of() %}
{% set product_families = "('Medical IDs', 'Accessories')" %}

with lines as (
    select
        l.*,
        p.family,
        p.category,
        cast(l.ordered_at as date) as ordered_on,
        cast(l.net_amount - l.refunded_amount as double) as kept_amount,
        l.quantity - l.returned_quantity as kept_units
    from {{ ref('fct_order_lines') }} as l
    inner join {{ ref('dim_product') }} as p
        on l.product_id = p.product_id
),

product_lines as (
    select * from lines where family in {{ product_families }}
),

g16 as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num='net_amount', den='list_amount',
        channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from product_lines
    where promotional = 0
),

g24_sales as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num='kept_amount',
        channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from product_lines
),

g24_units as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num='kept_units',
        channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from product_lines
    where net_amount > 0
),

g28_asp as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num='kept_amount', den='kept_units',
        channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from product_lines
    where net_amount > 0
),

paid_orders as (
    select order_id, member_id, min(ordered_on) as ordered_on, min(sales_channel) as sales_channel,
        sum(kept_units) as units
    from product_lines
    where net_amount > 0
    group by order_id, member_id
),

g28_upt as (
    select {{ kpi_event('ordered_on', 'member_id', num='units', channel=kpi_channel('sales_channel')) }}
    from paid_orders
),

-- Product sales by the buyer's plan status when they bought.
g29 as (
    select {{ kpi_event(
        'l.ordered_on', 'l.member_id',
        num='case when t.member_id is not null then l.kept_amount else 0 end',
        den='l.kept_amount', funding="coalesce(t.funding_source, 'No active plan')",
        channel=kpi_channel('l.sales_channel'), product=kpi_product('l.family', 'l.category')
    ) }}
    from product_lines as l
    left join {{ ref('kpi_member_terms') }} as t
        on l.member_id = t.member_id
        and l.ordered_on >= t.starts_on and l.ordered_on < t.covered_until
),

g30 as (
    select {{ kpi_event(
        'ordered_on', 'member_id', key='member_id',
        num='case when earlier > 0 then 1 else 0 end', channel=kpi_channel('sales_channel')
    ) }}
    from (
        select
            *,
            count(*) over (
                partition by member_id order by ordered_on
                rows between unbounded preceding and 1 preceding
            ) as earlier
        from paid_orders
    ) as ranked
),

g31 as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num='kept_amount - coalesce(cost_amount, 0)', den='kept_amount',
        channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from product_lines
    where net_amount > 0
),

ids_shipped as (
    select * from product_lines
    where family = 'Medical IDs' and promotional = 0
        and date_add('day', 10, ordered_on) <= {{ as_of }}
),

g32_return as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num="case when return_type = 'Return' then returned_quantity else 0 end",
        den='quantity', channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from ids_shipped
),

g32_refund as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num="case when return_type = 'Refund' then quantity else 0 end",
        den='quantity', channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from ids_shipped
),

g32_replacement as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num="case when return_type = 'Replacement' then returned_quantity else 0 end",
        den='quantity', channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from ids_shipped
),

g38 as (
    select {{ kpi_event(
        'ordered_on', 'member_id', num='case when promotional = 1 then quantity else 0 end',
        den='quantity', channel=kpi_channel('sales_channel'), product=kpi_product('family', 'category')
    ) }}
    from product_lines
),

computed as (
    {{ kpi('G16.price_realization', 'M', 'rate', 'g16') }}
    union all {{ kpi('G24.net_sales', 'W', 'sum', 'g24_sales') }}
    union all {{ kpi('G24.net_units', 'W', 'sum', 'g24_units') }}
    union all {{ kpi('x.G26.net_sales', 'M', 'sum', 'g24_sales') }}
    union all {{ kpi('G28.asp', 'W', 'rate', 'g28_asp') }}
    union all {{ kpi('G28.upt', 'W', 'mean', 'g28_upt') }}
    union all {{ kpi('G29.plan_holder_share', 'W', 'rate', 'g29') }}
    union all {{ kpi('G30.repeat_rate', 'M', 'distinct_rate', 'g30') }}
    union all {{ kpi('G31.gross_margin', 'M', 'rate', 'g31') }}
    union all {{ kpi('G32.return_rate', 'M', 'rate', 'g32_return') }}
    union all {{ kpi('G32.refund_rate', 'M', 'rate', 'g32_refund') }}
    union all {{ kpi('G32.replacement_rate', 'M', 'rate', 'g32_replacement') }}
    union all {{ kpi('G38.promotional_share', 'M', 'rate', 'g38') }}
)

select * from computed
