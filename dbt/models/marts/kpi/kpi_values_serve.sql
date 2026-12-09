-- Serve: emergency response, member service, fulfilment and data health.
{% set as_of = kpi_as_of() %}
{% set emergency = "('Emergency call', 'Wandering incident')" %}

with cases as (
    select * from {{ ref('fct_cases') }}
),

-- Calls offered to the 24/7 emergency line, answered or not.
emergency_calls as (
    select * from cases
    where case_type in {{ emergency }} and origin = 'Phone' and direction = 'Inbound'
),

answered as (
    select * from emergency_calls where abandoned = 0
),

-- Member service: everything that is not the emergency line.
service as (
    select * from cases where case_type not in {{ emergency }}
),

s1 as (
    select {{ kpi_event('opened_at', 'member_id', num='case when abandoned = 0 and answer_seconds <= 10 then 1 else 0 end') }}
    from emergency_calls
),

s2 as (
    select {{ kpi_event('opened_at', 'member_id', num='answer_seconds') }}
    from answered
),

s3 as (
    select {{ kpi_event('opened_at', 'member_id', num='abandoned') }}
    from emergency_calls
),

s4 as (
    select {{ kpi_event('opened_at', 'member_id', num='case when info_handoff_seconds <= 120 then 1 else 0 end') }}
    from answered
),

s5 as (
    select {{ kpi_event('opened_at', 'member_id', num='critical_defect') }}
    from answered
    where qa_reviewed = 1
),

s7 as (
    select {{ kpi_event('opened_at', 'member_id', num='resolved_first_contact', channel=kpi_channel('origin')) }}
    from service
    where resolved_first_contact is not null
        and date_add('day', 7, cast(opened_at as date)) <= {{ as_of }}
),

s8 as (
    select {{ kpi_event('closed_at', 'member_id', num='case when csat_score >= 4 then 1 else 0 end', channel=kpi_channel('origin')) }}
    from service
    where csat_score is not null
),

s9 as (
    select {{ kpi_event('opened_at', 'member_id', num='qa_score', channel=kpi_channel('origin')) }}
    from service
    where qa_score is not null
),

s10 as (
    select {{ kpi_event('opened_at', 'member_id', num='handle_minutes', channel=kpi_channel('origin')) }}
    from service
    where handle_minutes is not null
),

s11_inbound as (
    select {{ kpi_event('opened_at', 'member_id', channel=kpi_channel('origin')) }}
    from service
    where direction = 'Inbound'
),

s11_outbound as (
    select {{ kpi_event('opened_at', 'member_id', channel=kpi_channel('origin')) }}
    from service
    where direction = 'Outbound'
),

-- Phone revenue against the member service calls that were answered.
s12 as (
    select {{ kpi_event('ordered_at', 'member_id', num='amount', den='0', channel="'Phone'") }}
    from {{ ref('fct_member_orders') }}
    where sales_channel = 'Phone'
    union all
    select {{ kpi_event('opened_at', 'member_id', num='0', den='1', channel="'Phone'") }}
    from service
    where origin = 'Phone' and direction = 'Inbound' and abandoned = 0
),

orders as (
    select * from {{ ref('fct_member_orders') }}
),

s13_otif as (
    select {{ kpi_event('promised_on', 'member_id', num='on_time_in_full', channel=kpi_channel('sales_channel')) }}
    from orders
    where on_time_in_full is not null
),

s13_cycle as (
    select {{ kpi_event('ordered_at', 'member_id', num='days_to_ship', channel=kpi_channel('sales_channel')) }}
    from orders
    where days_to_ship is not null
),

s14 as (
    select {{ kpi_event('ordered_at', 'member_id', num='engraving_held', channel=kpi_channel('sales_channel')) }}
    from orders
    where engraving_held is not null
),

computed as (
    {{ kpi('S1.service_level', 'W', 'rate', 's1') }}
    union all {{ kpi('S2.answer_p95', 'W', 'p95', 's2') }}
    union all {{ kpi('S3.abandonment_rate', 'W', 'rate', 's3') }}
    union all {{ kpi('S4.handoff_rate', 'W', 'rate', 's4') }}
    union all {{ kpi('S5.critical_defect_rate', 'W', 'rate', 's5') }}
    union all {{ kpi('S7.fcr', 'W', 'rate', 's7') }}
    union all {{ kpi('S8.csat', 'W', 'rate', 's8') }}
    union all {{ kpi('S9.qa_score', 'W', 'mean', 's9') }}
    union all {{ kpi('S10.aht', 'M', 'mean', 's10') }}
    union all {{ kpi('S11.inbound_contacts', 'W', 'sum', 's11_inbound') }}
    union all {{ kpi('S11.outbound_contacts', 'W', 'sum', 's11_outbound') }}
    union all {{ kpi('S12.revenue_per_call', 'M', 'rate', 's12') }}
    union all {{ kpi('S13.otif', 'W', 'rate', 's13_otif') }}
    union all {{ kpi('S13.cycle_days', 'W', 'median', 's13_cycle') }}
    union all {{ kpi('S14.engraving_hold_rate', 'W', 'rate', 's14') }}
),

-- S28: Salesforce feeds that arrived within their eight-day window, for the last
-- complete week. Only the newest load of each feed is kept, so earlier weeks are unknown.
feeds as (
    {% for feed in [
        'sf_account', 'sf_product', 'sf_campaign', 'sf_opportunity',
        'sf_opportunity_line_item', 'sf_membership', 'sf_case', 'sf_campaign_member',
        'sf_payment_attempt'
    ] %}
    select '{{ feed }}' as feed, max(_loaded_at) as loaded_at
    from {{ source('salesforce', feed) }}
    {{ 'union all' if not loop.last }}
    {% endfor %}
),

s28 as (
    select
        'S28.feeds_on_time' as component_id,
        'W' as grain,
        date_add('week', -1, date_trunc('week', {{ as_of }})) as period_start,
        'All' as dimension,
        'All' as segment,
        cast(count_if(
            loaded_at >= cast(date_add('day', -8, {{ as_of }}) as timestamp)
        ) as double) / count(*) as value,
        cast(count_if(
            loaded_at >= cast(date_add('day', -8, {{ as_of }}) as timestamp)
        ) as double) as numerator,
        cast(count(*) as double) as denominator,
        count(*) as sample_size
    from feeds
)

select * from computed
union all select * from s28
