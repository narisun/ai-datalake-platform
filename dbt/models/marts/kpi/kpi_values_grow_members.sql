-- Working table for the Grow KPIs about members: acquisition, the cost and value of a
-- new member, email, plan take-up and partner enrolment, calculated from events.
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

orders as (
    select * from {{ ref('fct_member_orders') }}
),

campaigns as (
    select * from {{ ref('dim_campaign') }}
),

-- Campaign spend, spread evenly over the days each campaign ran.
spend as (
    select
        c.campaign_id,
        c.campaign_type,
        c.goal,
        d.day,
        cast(c.actual_cost as double)
            / (date_diff('day', c.start_date, least(c.end_date, {{ as_of }})) + 1) as daily
    from campaigns as c
    cross join unnest(sequence(c.start_date, least(c.end_date, {{ as_of }}))) as d (day)
    where c.start_date <= {{ as_of }} and c.actual_cost > 0
),

first_terms as (
    select * from {{ ref('kpi_member_terms') }} where term_number = 1
),

-- Members acquired through a campaign: their first plan order credited to one.
acquired as (
    select o.member_id, o.ordered_at, c.campaign_type, c.goal
    from orders as o
    inner join campaigns as c
        on o.campaign_id = c.campaign_id
    where o.order_type = 'New Member'
),

g1 as (
    select {{ kpi_event('starts_on', 'member_id', key='member_id', funding='funding_source') }}
    from first_terms
    where enrollment_channel = 'Direct'
),

g21 as (
    select {{ kpi_event('starts_on', 'member_id', key='member_id', funding='funding_source') }}
    from first_terms
    where enrollment_channel = 'Partner'
),

g2 as (
    select {{ kpi_event('day', num='daily', den='0', only=['channel'], channel=kpi_channel('campaign_type')) }}
    from spend
    where goal in ('Acquisition', 'Awareness')
    union all
    select {{ kpi_event('ordered_at', num='0', den='1', only=['channel'], channel=kpi_channel('campaign_type')) }}
    from acquired
    where goal in ('Acquisition', 'Awareness')
),

g3 as (
    select {{ kpi_event('o.ordered_at', num='o.amount', den='0', only=['channel'], channel=kpi_channel('c.campaign_type')) }}
    from orders as o
    inner join campaigns as c
        on o.campaign_id = c.campaign_id
    where c.goal in ('Acquisition', 'Awareness')
    union all
    select {{ kpi_event('day', num='0', den='daily', only=['channel'], channel=kpi_channel('campaign_type')) }}
    from spend
    where goal in ('Acquisition', 'Awareness')
),

emails as (
    select r.*
    from {{ ref('fct_campaign_responses') }} as r
    inner join campaigns as c
        on r.campaign_id = c.campaign_id
    where c.campaign_type = 'Email'
),

g5_ctr as (
    select {{ kpi_event('added_at', 'member_id', num="case when status in ('Clicked', 'Responded') then 1 else 0 end", channel="'Web'") }}
    from emails
),

g5_unsubscribe as (
    select {{ kpi_event('added_at', 'member_id', num="case when status = 'Unsubscribed' then 1 else 0 end", channel="'Web'") }}
    from emails
),

g12 as (
    select {{ kpi_event('ordered_at', 'member_id', num='product_amount', channel=kpi_channel('sales_channel')) }}
    from orders
    where product_units > 0
),

g13 as (
    select {{ kpi_event('ordered_at', 'member_id', num="case when basket = 'Mixed' then 1 else 0 end", channel=kpi_channel('sales_channel')) }}
    from orders
    where engraving_held is not null
),

-- People whose first purchase was an ID without a plan, and whether they took up a
-- plan within 90 days. Cohorts younger than 90 days are not yet known.
product_only as (
    select
        o.member_id,
        min(o.ordered_at) as first_bought_at,
        min(c.first_plan_on) as first_plan_on
    from orders as o
    inner join {{ ref('kpi_member_context') }} as c
        on o.member_id = c.member_id
    where o.order_type = 'Product Only'
    group by o.member_id
),

g14 as (
    select {{ kpi_event(
        'first_bought_at', 'member_id',
        num="case when first_plan_on <= date_add('day', 90, cast(first_bought_at as date)) then 1 else 0 end",
        lifecycle="'No plan yet'", funding="'No active plan'"
    ) }}
    from product_only
    where date_add('day', 90, cast(first_bought_at as date)) <= {{ as_of }}
),

g15 as (
    select {{ kpi_event('ordered_at', 'member_id', num='case when product_units > 0 then 1 else 0 end', channel=kpi_channel('sales_channel')) }}
    from orders
    where order_type = 'Renewal'
),

-- Acquisition economics. Cost scope: campaign spend on acquisition and awareness.
-- Contribution: plan fee less 3% payment processing and an assumed $6 a year to serve.
contribution as (
    select
        t.member_id,
        t.starts_on,
        t.annual_fee * 0.97 - 6 as yearly,
        coalesce(sum(l.kept_amount - coalesce(l.cost_amount, 0)), 0) as first_order_margin
    from first_terms as t
    left join product_lines as l
        on t.member_id = l.member_id and l.order_type = 'New Member'
    where t.funding_source = 'Self-paid' and t.enrollment_channel = 'Direct'
    group by t.member_id, t.starts_on, t.annual_fee
),

-- Renewal rate of self-paid terms that came due in the four quarters before each quarter.
renewal_outlook as (
    select
        q.quarter_start,
        avg(cast(m.renewed as double)) as renewal_rate
    from unnest(
        sequence(date '2021-01-01', date_trunc('quarter', {{ as_of }}), interval '3' month)
    ) as q (quarter_start)
    inner join {{ ref('fct_memberships') }} as m
        on m.ends_on >= date_add('year', -1, q.quarter_start)
        and m.ends_on < q.quarter_start
        and m.renewed is not null
        and m.funding_source = 'Self-paid'
    group by q.quarter_start
),

-- Expected commercial value over five years: first-order product margin plus each year's
-- contribution, weighted by the chance the member is still renewing.
lifetime as (
    select
        c.member_id,
        c.starts_on,
        c.yearly,
        c.first_order_margin + c.yearly
            * (1 - power(r.renewal_rate, 5)) / (1 - r.renewal_rate) as value
    from contribution as c
    inner join renewal_outlook as r
        on r.quarter_start = date_trunc('quarter', c.starts_on)
),

g17 as (
    select {{ kpi_event('day', num='daily', den='0', only=['channel'], channel=kpi_channel('campaign_type')) }}
    from spend
    where goal in ('Acquisition', 'Awareness')
    union all
    select {{ kpi_event('t.starts_on', num='0', den='1', only=['channel'], channel=kpi_channel('c.preferred_channel')) }}
    from first_terms as t
    inner join {{ ref('member') }} as c
        on t.member_id = c.member_id
    where t.funding_source = 'Self-paid' and t.enrollment_channel = 'Direct'
),

g18 as (
    select {{ kpi_event('starts_on', 'member_id', num='value') }}
    from lifetime
),

g20_monthly as (
    select {{ kpi_event('starts_on', 'member_id', num='yearly / 12') }}
    from contribution
),

partner_pipeline as (
    select o.*, p.program, p.region
    from {{ ref('fct_partner_opportunities') }} as o
    inner join {{ ref('dim_partner') }} as p
        on o.partner_id = p.partner_id
),

g22 as (
    select {{ kpi_event(
        'qualified_at',
        num="case when won = 1 and closes_on <= date_add('day', 180, cast(qualified_at as date)) then 1 else 0 end",
        only=['partner', 'geography'], partner='program', geography='region'
    ) }}
    from partner_pipeline
    where date_add('day', 180, cast(qualified_at as date)) <= {{ as_of }}
),

g23 as (
    select {{ kpi_event('closes_on', num='won', only=['partner', 'geography'], partner='program', geography='region') }}
    from partner_pipeline
    where won is not null
),

computed as (
    {{ kpi('G1.new_members', 'W', 'sum', 'g1') }}
    union all {{ kpi('G2.cpa', 'W', 'rate', 'g2') }}
    union all {{ kpi('G3.roas', 'W', 'rate', 'g3') }}
    union all {{ kpi('G5.click_rate', 'M', 'rate', 'g5_ctr') }}
    union all {{ kpi('G5.unsubscribe_rate', 'M', 'rate', 'g5_unsubscribe') }}
    union all {{ kpi('G12.product_aov', 'W', 'mean', 'g12') }}
    union all {{ kpi('G13.attach_rate', 'W', 'rate', 'g13') }}
    union all {{ kpi('G14.conversion', 'W', 'rate', 'g14') }}
    union all {{ kpi('G15.attach_at_renewal', 'M', 'rate', 'g15') }}
    union all {{ kpi('G17.cac', 'Q', 'rate', 'g17') }}
    union all {{ kpi('G18.clv', 'Q', 'mean', 'g18') }}
    union all {{ kpi('x.G20.monthly_contribution', 'Q', 'mean', 'g20_monthly') }}
    union all {{ kpi('G21.new_members', 'W', 'sum', 'g21') }}
    union all {{ kpi('G22.lead_conversion', 'M', 'rate', 'g22') }}
    union all {{ kpi('G23.win_rate', 'M', 'rate', 'g23') }}
)

select * from computed
