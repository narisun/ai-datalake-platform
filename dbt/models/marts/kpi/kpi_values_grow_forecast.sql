-- Working table for the Grow KPIs that look across weeks: the five best sellers' share,
-- the demand forecast and its accuracy, and the seasonal index.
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

-- G25: how concentrated sales are in the five best sellers of each week.
weekly_products as (
    select
        date_trunc('week', ordered_on) as period_start,
        product_id,
        sum(kept_amount) as sales,
        sum(kept_units) as units
    from product_lines
    where net_amount > 0
    group by 1, 2
),

g25 as (
    select
        'G25.top5_share' as component_id, 'W' as grain, period_start,
        'All' as dimension, 'All' as segment,
        sum(case when rank_by_sales <= 5 then sales end) / nullif(sum(sales), 0) as value,
        sum(case when rank_by_sales <= 5 then sales end) as numerator,
        sum(sales) as denominator, count(*) as sample_size
    from (
        select *, rank() over (partition by period_start order by sales desc) as rank_by_sales
        from weekly_products
    ) as ranked
    where date_add('week', 1, period_start) <= {{ as_of }}
        and period_start >= date '2021-01-01'
    group by period_start
),

-- Demand forecasting (G33 to G35): weekly paid units, overall and by product group.
weekly_units as (
    select date_trunc('week', ordered_on) as week, 'All' as dimension, 'All' as segment,
        cast(sum(kept_units) as double) as units
    from product_lines
    where net_amount > 0
    group by 1
    union all
    select date_trunc('week', ordered_on), 'Product', {{ kpi_product('family', 'category') }},
        cast(sum(kept_units) as double)
    from product_lines
    where net_amount > 0
    group by 1, 3
),

complete_weeks as (
    select * from weekly_units where date_add('week', 1, week) <= {{ as_of }}
),

-- Seasonal naive forecast: the same week last year, scaled by how the last 13 weeks
-- compare with the same 13 weeks a year before.
trend as (
    select
        w.week,
        w.dimension,
        w.segment,
        sum(case when h.week > date_add('week', -13, w.week) then h.units end)
            / nullif(sum(case when h.week <= date_add('week', -52, w.week)
                and h.week > date_add('week', -65, w.week) then h.units end), 0) as growth
    from complete_weeks as w
    inner join complete_weeks as h
        on h.dimension = w.dimension and h.segment = w.segment
        and h.week <= w.week and h.week > date_add('week', -65, w.week)
    group by 1, 2, 3
),

-- A forecast made at the end of each week for each of the next four weeks.
forecasts as (
    select
        t.week as made_for_week,
        date_add('week', h.ahead, t.week) as target_week,
        t.dimension,
        t.segment,
        ly.units * t.growth as forecast
    from trend as t
    cross join unnest(sequence(1, 4)) as h (ahead)
    inner join weekly_units as ly
        on ly.dimension = t.dimension and ly.segment = t.segment
        and ly.week = date_add('week', h.ahead - 52, t.week)
),

g33 as (
    select
        'G33.forecast_units_4w' as component_id, 'W' as grain, made_for_week as period_start,
        dimension, segment, sum(forecast) as value, sum(forecast) as numerator,
        cast(null as double) as denominator, count(*) as sample_size
    from forecasts
    where made_for_week >= date '2021-01-01'
    group by 1, 2, 3, 4, 5
),

-- Accuracy of the forecasts made four weeks ahead, by the month of the target week.
accuracy as (
    select
        date_trunc('month', f.target_week) as period_start,
        f.dimension,
        f.segment,
        sum(abs(f.forecast - a.units)) as absolute_error,
        sum(f.forecast - a.units) as error,
        sum(a.units) as actual,
        count(*) as weeks
    from forecasts as f
    inner join complete_weeks as a
        on a.dimension = f.dimension and a.segment = f.segment and a.week = f.target_week
    where f.target_week = date_add('week', 4, f.made_for_week)
    group by 1, 2, 3
),

g34 as (
    select 'G34.wape' as component_id, 'M' as grain, period_start, dimension, segment,
        absolute_error / nullif(actual, 0) as value, absolute_error as numerator,
        actual as denominator, weeks as sample_size
    from accuracy
    where date_add('month', 1, period_start) <= {{ as_of }}
    union all
    select 'G34.bias', 'M', period_start, dimension, segment,
        error / nullif(actual, 0), error, actual, weeks
    from accuracy
    where date_add('month', 1, period_start) <= {{ as_of }}
),

-- Seasonal index: average weekly units in a quarter against the average week of the
-- 52 weeks ending with that quarter.
g35 as (
    select
        'G35.seasonal_index' as component_id, 'Q' as grain, q.period_start,
        q.dimension, q.segment,
        avg(case when w.week >= q.period_start then w.units end)
            / nullif(avg(w.units), 0) as value,
        avg(case when w.week >= q.period_start then w.units end) as numerator,
        avg(w.units) as denominator,
        count(*) as sample_size
    from (
        select distinct date_trunc('quarter', week) as period_start, dimension, segment
        from complete_weeks
    ) as q
    inner join complete_weeks as w
        on w.dimension = q.dimension and w.segment = q.segment
        and w.week < date_add('quarter', 1, q.period_start)
        and w.week >= date_add('week', -52, date_add('quarter', 1, q.period_start))
    where date_add('quarter', 1, q.period_start) <= {{ as_of }}
        and q.period_start >= date '2022-01-01'
    group by 1, 2, 3, 4, 5
)

select component_id, grain, period_start, dimension, segment,
    cast(value as double) as value, cast(numerator as double) as numerator,
    cast(denominator as double) as denominator, cast(sample_size as bigint) as sample_size
from g25
union all select component_id, grain, period_start, dimension, segment,
    cast(value as double), cast(numerator as double), cast(denominator as double),
    cast(sample_size as bigint) from g33
union all select component_id, grain, period_start, dimension, segment,
    cast(value as double), cast(numerator as double), cast(denominator as double),
    cast(sample_size as bigint) from g34
union all select component_id, grain, period_start, dimension, segment,
    cast(value as double), cast(numerator as double), cast(denominator as double),
    cast(sample_size as bigint) from g35
