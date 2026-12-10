-- Working table for the Retain KPIs (active coverage, renewals, retention, recurring
-- revenue, renewal payments, partner continuity and commercial contribution): every
-- value calculated directly from events. kpi_values_retain adds the rates over R1.
{% set as_of = kpi_as_of() %}

with terms as (
    select * from {{ ref('kpi_member_terms') }}
),

-- Coverage starting and ending: +1 when a term starts, -1 when its coverage ends.
coverage_changes as (
    select member_id, starts_on as changed_on, 1 as change, funding_source,
        annual_fee / 12 as mrr
    from terms
    union all
    select member_id, covered_until, -1, funding_source, annual_fee / 12
    from terms
    where covered_until <= {{ as_of }}
),

r1 as (
    select {{ kpi_event('changed_on', 'member_id', num='change', funding='funding_source', lifecycle="'n/a'") }}
    from coverage_changes
),

r5 as (
    select {{ kpi_event('changed_on', 'member_id', num='change * mrr', funding='funding_source', lifecycle="'n/a'") }}
    from coverage_changes
),

-- Terms that came due: reached their end date without being cancelled first.
due as (
    select * from terms
    where status in ('Renewed', 'Expired') and ends_on <= {{ as_of }}
),

r2 as (
    select {{ kpi_event('ends_on', 'member_id', num="case when status = 'Renewed' then 1 else 0 end", funding='funding_source') }}
    from due
),

months as (
    select * from {{ ref('kpi_member_months') }}
),

r3_retention as (
    select {{ kpi_event('month_start', 'member_id', num='active_at_end', funding='funding_source') }}
    from months
),

r3_churn as (
    select {{ kpi_event('month_start', 'member_id', num='1 - active_at_end', funding='funding_source') }}
    from months
),

r6 as (
    select {{ kpi_event('month_start', 'member_id', num='mrr_end', den='mrr_start', funding='funding_source') }}
    from months
),

terminations as (
    select member_id, cancelled_on, funding_source, cancellation_reason
    from terms
    where cancelled_on is not null and cancelled_on <= {{ as_of }}
),

r4_cancelled as (
    select {{ kpi_event('cancelled_on', 'member_id', funding='funding_source', lifecycle="'n/a'") }}
    from terminations
    where cancellation_reason <> 'Member deceased'
),

r4_died as (
    select {{ kpi_event('cancelled_on', 'member_id', funding='funding_source', lifecycle="'n/a'") }}
    from terminations
    where cancellation_reason = 'Member deceased'
),

-- Completed renewals of direct, self-paid members, dated when the new term began.
direct_renewals as (
    select * from terms
    where renewal_route in ('Automatic', 'MSA-assisted', 'Member-initiated')
        and funding_source = 'Self-paid' and enrollment_channel = 'Direct'
),

r7 as (
    select {{ kpi_event('starts_on', 'member_id', num="case when renewal_route = 'Automatic' then 1 else 0 end", funding='funding_source') }}
    from direct_renewals
),

-- Lapsed terms, and whether the member came back within 12 months.
lapsed as (
    select * from terms where status = 'Expired' and ends_on <= {{ as_of }}
),

r8 as (
    select {{ kpi_event(
        'ends_on', 'member_id',
        num="case when next_starts_on <= date_add('day', 365, ends_on) then 1 else 0 end",
        funding='funding_source'
    ) }}
    from lapsed
    where date_add('day', 365, ends_on) <= {{ as_of }}
),

r9 as (
    select {{ kpi_event("date_add('day', 91, ends_on)", 'member_id', funding='funding_source') }}
    from lapsed
    where (next_starts_on is null or next_starts_on > date_add('day', 91, ends_on))
        and date_add('day', 91, ends_on) <= {{ as_of }}
),

attempts as (
    select a.*, t.funding_source
    from {{ ref('fct_payment_attempts') }} as a
    left join terms as t
        on a.membership_id = t.membership_id
),

r10 as (
    select {{ kpi_event('attempted_at', 'member_id', num='approved', funding='funding_source') }}
    from attempts
    where attempt_number = 1
),

r11 as (
    select {{ kpi_event('attempted_at', 'member_id', num='approved', funding='funding_source') }}
    from attempts
),

r12_count as (
    select {{ kpi_event('attempted_at', 'member_id', funding='funding_source') }}
    from attempts
    where approved = 0
),

r12_rate as (
    select {{ kpi_event('attempted_at', 'member_id', num='1 - approved', funding='funding_source') }}
    from attempts
),

-- Renewal obligations: one per term that came due with a payment attempt.
obligations as (
    select
        membership_id,
        min(member_id) as member_id,
        min(funding_source) as funding_source,
        min(case when attempt_number = 1 then attempted_at end) as first_attempt_at,
        max(case when attempt_number = 1 then approved end) as first_approved,
        min(case when approved = 1 then attempted_at end) as paid_at,
        max(case when approved = 1 then amount end) as paid_amount,
        max(case when approved = 1 and route = 'MSA-assisted' then 1 else 0 end) as paid_by_msa
    from attempts
    group by membership_id
),

failed as (
    select *,
        case when paid_at <= date_add('day', 30, first_attempt_at) then 1 else 0 end as recovered
    from obligations
    where first_approved = 0
        and date_add('day', 30, cast(first_attempt_at as date)) <= {{ as_of }}
),

r13_rate as (
    select {{ kpi_event('first_attempt_at', 'member_id', num='recovered', funding='funding_source') }}
    from failed
),

r13_dollars as (
    select {{ kpi_event('first_attempt_at', 'member_id', num='recovered * paid_amount', funding='funding_source') }}
    from failed
),

-- Obligations handed to member service agents: the outreach call, its cost (agent time
-- at an assumed $0.75 a minute) and whether the agent collected the payment.
outreach as (
    select
        c.membership_id,
        min(c.member_id) as member_id,
        min(c.opened_at) as assigned_at,
        sum(coalesce(c.handle_minutes, 0)) * 0.75 as cost
    from {{ ref('fct_cases') }} as c
    where c.case_type = 'Renewal outreach' and c.membership_id is not null
    group by c.membership_id
),

msa as (
    select o.*, coalesce(b.paid_by_msa, 0) as recovered, t.funding_source
    from outreach as o
    left join obligations as b
        on o.membership_id = b.membership_id
    left join terms as t
        on o.membership_id = t.membership_id
),

r14_rate as (
    select {{ kpi_event('assigned_at', 'member_id', num='recovered', funding='funding_source') }}
    from msa
),

r14_cost as (
    select {{ kpi_event('assigned_at', 'member_id', num='cost', den='recovered', funding='funding_source') }}
    from msa
),

r17_members as (
    select {{ kpi_event('starts_on', 'member_id', key='member_id', funding='funding_source') }}
    from terms
    where renewal_route = 'Partner authorization'
),

r17_continuity as (
    select {{ kpi_event(
        'ends_on', 'member_id',
        num="case when status = 'Renewed' and next_starts_on = ends_on then 1 else 0 end",
        funding='funding_source'
    ) }}
    from due
    where enrollment_channel = 'Partner' and funding_source = 'Partner-funded'
),

-- Commercial contribution: sales kept after refunds, less cost of goods and 2.9% card
-- processing. Donations are not commercial revenue.
r18 as (
    select {{ kpi_event(
        'ordered_at', 'member_id',
        num='(net_amount - refunded_amount) - coalesce(cost_amount, 0) - 0.029 * net_amount',
        den='net_amount - refunded_amount', channel=kpi_channel('sales_channel')
    ) }}
    from {{ ref('fct_order_lines') }}
),

computed as (
    {{ kpi('R1.active_members', 'W', 'running', 'r1') }}
    union all {{ kpi('R2.renewal_rate', 'W', 'rate', 'r2') }}
    union all {{ kpi('R3.retention_rate', 'M', 'rate', 'r3_retention') }}
    union all {{ kpi('R3.churn_rate', 'M', 'rate', 'r3_churn') }}
    union all {{ kpi('x.R4.cancelled', 'W', 'sum', 'r4_cancelled') }}
    union all {{ kpi('x.R4.died', 'W', 'sum', 'r4_died') }}
    union all {{ kpi('R5.mrr', 'M', 'running', 'r5') }}
    union all {{ kpi('R6.nrr', 'M', 'rate', 'r6') }}
    union all {{ kpi('R7.automatic_share', 'W', 'rate', 'r7') }}
    union all {{ kpi('R8.reactivation_rate', 'W', 'rate', 'r8') }}
    union all {{ kpi('R9.newly_inactive', 'W', 'sum', 'r9') }}
    union all {{ kpi('R10.first_attempt_rate', 'W', 'rate', 'r10') }}
    union all {{ kpi('R11.approval_rate', 'W', 'rate', 'r11') }}
    union all {{ kpi('R12.declines', 'W', 'sum', 'r12_count') }}
    union all {{ kpi('R12.decline_rate', 'W', 'rate', 'r12_rate') }}
    union all {{ kpi('R13.recovery_rate', 'W', 'rate', 'r13_rate') }}
    union all {{ kpi('R13.recovered_amount', 'W', 'sum', 'r13_dollars') }}
    union all {{ kpi('R14.msa_recovery_rate', 'M', 'rate', 'r14_rate') }}
    union all {{ kpi('R14.cost_per_recovery', 'M', 'rate', 'r14_cost') }}
    union all {{ kpi('R17.partner_renewals', 'W', 'distinct', 'r17_members') }}
    union all {{ kpi('R17.continuity_rate', 'W', 'rate', 'r17_continuity') }}
    union all {{ kpi('R18.contribution_margin', 'M', 'rate', 'r18') }}
)

select * from computed
