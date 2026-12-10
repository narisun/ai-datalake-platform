-- Grow KPIs: the values calculated from events, plus the ratios between them (LTV to
-- CAC, payback months and year-over-year growth). The values themselves are calculated
-- in three working tables, because Trino plans a CTE again for every reference to it.
with computed as (
    select * from {{ ref('kpi_values_grow_members') }}
    union all
    select * from {{ ref('kpi_values_grow_products') }}
    union all
    select * from {{ ref('kpi_values_grow_forecast') }}
),

-- Ratios of other components.
derived as (
    -- LTV:CAC and months to pay back acquisition cost, overall.
    select
        'G19.ltv_to_cac' as component_id, 'Q' as grain, clv.period_start,
        'All' as dimension, 'All' as segment,
        clv.value / nullif(cac.value, 0) as value, clv.value as numerator,
        cac.value as denominator, clv.sample_size
    from computed as clv
    inner join computed as cac
        on cac.component_id = 'G17.cac' and cac.period_start = clv.period_start
        and cac.dimension = 'All'
    where clv.component_id = 'G18.clv' and clv.dimension = 'All'
    union all
    select
        'G20.payback_months', 'Q', cac.period_start, 'All', 'All',
        cac.value / nullif(m.value, 0), cac.value, m.value, m.sample_size
    from computed as cac
    inner join computed as m
        on m.component_id = 'x.G20.monthly_contribution' and m.period_start = cac.period_start
        and m.dimension = 'All'
    where cac.component_id = 'G17.cac' and cac.dimension = 'All'
    union all
    -- Year-over-year product sales growth, where last year's sales were positive.
    select
        'G26.yoy_growth', 'M', cur.period_start, cur.dimension, cur.segment,
        (cur.value - prior.value) / prior.value, cur.value - prior.value, prior.value,
        cur.sample_size
    from computed as cur
    inner join computed as prior
        on prior.component_id = cur.component_id
        and prior.dimension = cur.dimension and prior.segment = cur.segment
        and prior.period_start = date_add('year', -1, cur.period_start)
    where cur.component_id = 'x.G26.net_sales' and prior.value > 0
)

select * from computed where component_id not like 'x.%'
union all select * from derived
