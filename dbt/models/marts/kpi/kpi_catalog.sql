-- The 91 KPIs of the framework, from the register, with each component's latest overall
-- result. KPIs whose source system is not connected yet are listed with no value.
select
    r.component_id,
    r.kpi_id,
    r.pillar,
    r.kpi_name,
    r.component_name,
    r.unit,
    r.grain,
    r.direction,
    r.baseline_method,
    r.tolerance,
    r.tolerance_kind,
    r.status as source_status,
    r.missing_source,
    r.owner,
    r.definition,
    r.drill,
    l.period_start as latest_period,
    l.value as latest_value,
    l.baseline as latest_baseline,
    l.status as latest_status
from {{ ref('kpi_register') }} as r
left join {{ ref('kpi_results') }} as l
    on r.component_id = l.component_id and l.is_latest = 1 and l.dimension = 'All'
