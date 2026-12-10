-- One row per member per month they began with active coverage: were they still covered
-- at the month's end, and their recurring plan fees (normalised to a month) at both ends.
-- The opening cohort behind retention, churn and net revenue retention.
with months as (
    select month_start, date_add('day', -1, date_add('month', 1, month_start)) as month_end
    from unnest(
        sequence(date '2021-01-01', date_trunc('month', {{ kpi_as_of() }}), interval '1' month)
    ) as m (month_start)
),

opening as (
    select
        m.month_start,
        m.month_end,
        t.member_id,
        t.funding_source,
        t.annual_fee / 12 as mrr_start
    from months as m
    inner join {{ ref('kpi_member_terms') }} as t
        on t.starts_on <= m.month_start and m.month_start < t.covered_until
)

select
    o.month_start,
    o.member_id,
    o.funding_source,
    cast(o.mrr_start as double) as mrr_start,
    case when e.member_id is null then 0 else 1 end as active_at_end,
    cast(coalesce(e.annual_fee / 12, 0) as double) as mrr_end
from opening as o
left join {{ ref('kpi_member_terms') }} as e
    on o.member_id = e.member_id
    and e.starts_on <= o.month_end and o.month_end < e.covered_until
