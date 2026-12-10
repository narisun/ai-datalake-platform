-- Retain KPIs: values from kpi_values_retain_base, plus termination rates over the
-- members active when each week opened, and ARR.
with computed as (
    select * from {{ ref('kpi_values_retain_base') }}
),

-- Terminations as a share of the members active when the week opened. Weeks with no
-- terminations in a segment count as zero.
r4 as (
    select
        reason.component_id,
        'W' as grain,
        active.period_start,
        active.dimension,
        active.segment,
        coalesce(n.value, 0) / nullif(opening.value, 0) as value,
        coalesce(n.value, 0) as numerator,
        opening.value as denominator,
        opening.sample_size
    from computed as active
    inner join computed as opening
        on opening.component_id = 'R1.active_members'
        and opening.dimension = active.dimension and opening.segment = active.segment
        and opening.period_start = date_add('week', -1, active.period_start)
    cross join (
        values ('R4.cancellation_rate', 'x.R4.cancelled'), ('R4.death_rate', 'x.R4.died')
    ) as reason (component_id, source)
    left join computed as n
        on n.component_id = reason.source
        and n.dimension = active.dimension and n.segment = active.segment
        and n.period_start = active.period_start
    where active.component_id = 'R1.active_members'
),

arr as (
    select 'R5.arr' as component_id, grain, period_start, dimension, segment,
        value * 12 as value, numerator * 12 as numerator, denominator, sample_size
    from computed
    where component_id = 'R5.mrr'
)

select * from computed where component_id not like 'x.%'
union all select * from r4
union all select * from arr
