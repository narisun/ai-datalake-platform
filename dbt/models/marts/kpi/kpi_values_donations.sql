-- Donations: gifts, recurring and planned giving, solicitation and sponsored coverage.
-- Gifts are kept apart from commercial revenue.

with gifts as (
    select * from {{ ref('fct_donations') }}
),

d1_amount as (
    select {{ kpi_event('donated_at', 'member_id', num='amount', channel=kpi_channel('sales_channel')) }}
    from gifts
),

d1_count as (
    select {{ kpi_event('donated_at', 'member_id', channel=kpi_channel('sales_channel')) }}
    from gifts
),

d2_amount as (
    select {{ kpi_event('donated_at', 'member_id', num='amount', channel=kpi_channel('sales_channel')) }}
    from gifts
    where gift_type = 'Monthly'
),

d2_new as (
    select {{ kpi_event('first_gift_at', 'member_id', channel="'Web'") }}
    from (
        select member_id, min(donated_at) as first_gift_at
        from gifts
        where gift_type = 'Monthly'
        group by member_id
    ) as donors
),

d3 as (
    select {{ kpi_event('opened_at', 'member_id', num='donation_solicited', channel="'Phone'") }}
    from {{ ref('fct_cases') }}
    where solicitation_eligible = 1
),

-- Phone sales, and whether the same member gave on the phone that day.
phone_gifts as (
    select distinct member_id, cast(donated_at as date) as given_on
    from gifts
    where sales_channel = 'Phone'
),

d4 as (
    select {{ kpi_event(
        'o.ordered_at', 'o.member_id',
        num='case when g.member_id is null then 0 else 1 end', channel="'Phone'"
    ) }}
    from {{ ref('fct_member_orders') }} as o
    left join phone_gifts as g
        on o.member_id = g.member_id and cast(o.ordered_at as date) = g.given_on
    where o.sales_channel = 'Phone'
),

d5 as (
    select {{ kpi_event('referred_at', 'member_id') }}
    from {{ ref('fct_planned_gift_referrals') }}
),

sponsored as (
    select * from {{ ref('kpi_member_terms') }} where funding_source = 'Sponsored'
),

d6_members as (
    select {{ kpi_event('starts_on', 'member_id', funding="'Sponsored'", lifecycle="'n/a'") }}
    from sponsored
    union all
    select {{ kpi_event('covered_until', 'member_id', num='-1', funding="'Sponsored'", lifecycle="'n/a'") }}
    from sponsored
    where covered_until <= {{ kpi_as_of() }}
),

d6_activity as (
    select {{ kpi_event('starts_on', 'member_id', funding="'Sponsored'") }}
    from sponsored
)

{{ kpi('D1.amount', 'W', 'sum', 'd1_amount') }}
union all {{ kpi('D1.gifts', 'W', 'sum', 'd1_count') }}
union all {{ kpi('D1.average_gift', 'W', 'mean', 'd1_amount') }}
union all {{ kpi('D2.recurring_amount', 'W', 'sum', 'd2_amount') }}
union all {{ kpi('D2.new_recurring_donors', 'W', 'sum', 'd2_new') }}
union all {{ kpi('D3.solicitation_rate', 'W', 'rate', 'd3') }}
union all {{ kpi('D4.attachment_rate', 'M', 'rate', 'd4') }}
union all {{ kpi('D5.referrals', 'Q', 'sum', 'd5') }}
union all {{ kpi('D6.sponsored_members', 'W', 'running', 'd6_members') }}
union all {{ kpi('D6.sponsored_activity', 'W', 'sum', 'd6_activity') }}
