-- The monitoring layer. Each value is judged against its baseline in the KPI register:
-- the median of the previous 13 periods, the same period last year, or a target. The
-- allowed adverse movement is the register's tolerance, in points or percent.
--
--   Alert     beyond the band by more than half the tolerance, or any breach of a
--             component marked for immediate alerting
--   Watch     beyond the band by up to half the tolerance, or three adverse moves in a row
--   On track  within the band
--   No data, Suppressed (sample too small), Not assessed (no baseline, or informational)
with register as (
    select * from {{ ref('kpi_register') }} where status = 'Live'
),

valued as (
    select
        v.*,
        r.kpi_id, r.pillar, r.kpi_name, r.component_name, r.unit, r.direction,
        r.baseline_method, r.tolerance, r.tolerance_kind, r.min_sample, r.immediate_alert,
        r.target
    from {{ ref('kpi_values') }} as v
    inner join register as r
        on v.component_id = r.component_id
),

history as (
    select
        *,
        filter(
            array_agg(value) over (
                partition by component_id, dimension, segment order by period_start
                rows between 13 preceding and 1 preceding
            ),
            x -> x is not null
        ) as recent,
        lag(value, 1) over (partition by component_id, dimension, segment order by period_start) as prev1,
        lag(value, 2) over (partition by component_id, dimension, segment order by period_start) as prev2,
        lag(value, 3) over (partition by component_id, dimension, segment order by period_start) as prev3
    from valued
),

baselined as (
    select
        h.*,
        case h.baseline_method
            when 'median13' then
                case when cardinality(h.recent) >= 8 then (
                    element_at(array_sort(h.recent), (cardinality(h.recent) + 1) / 2)
                    + element_at(array_sort(h.recent), (cardinality(h.recent) + 2) / 2)
                ) / 2 end
            when 'prior_year' then ly.value
            when 'target' then h.target
        end as baseline
    from history as h
    left join valued as ly
        on h.baseline_method = 'prior_year'
        and ly.component_id = h.component_id
        and ly.dimension = h.dimension and ly.segment = h.segment
        and ly.period_start = case h.grain
            when 'W' then date_add('week', -52, h.period_start)
            else date_add('year', -1, h.period_start)
        end
),

banded as (
    select
        *,
        case tolerance_kind
            when 'pp' then tolerance / 100
            when 'pct' then abs(baseline) * tolerance / 100
            else tolerance
        end as allowance
    from baselined
),

judged as (
    select
        *,
        case direction
            when 'higher' then (baseline - allowance) - value
            when 'lower' then value - (baseline + allowance)
            when 'range' then abs(value - baseline) - allowance
        end as breach,
        coalesce(case direction
            when 'higher' then value < prev1 and prev1 < prev2 and prev2 < prev3
            when 'lower' then value > prev1 and prev1 > prev2 and prev2 > prev3
        end, false) as three_adverse
    from banded
),

statused as (
    select
        *,
        case
            when value is null then 'No data'
            when sample_size < min_sample then 'Suppressed'
            when direction = 'none' or baseline is null then 'Not assessed'
            when breach > 0 and (immediate_alert or breach > allowance / 2) then 'Alert'
            when breach > 0 then 'Watch'
            when three_adverse then 'Watch'
            else 'On track'
        end as status
    from judged
)

select
    concat_ws('|', component_id, cast(period_start as varchar), dimension, segment) as result_id,
    component_id,
    kpi_id,
    pillar,
    kpi_name,
    component_name,
    unit,
    grain,
    period_start,
    case grain
        when 'W' then date_add('day', 6, period_start)
        when 'M' then date_add('day', -1, date_add('month', 1, period_start))
        else date_add('day', -1, date_add('quarter', 1, period_start))
    end as period_end,
    dimension,
    segment,
    value,
    baseline,
    case when direction in ('higher', 'range') then baseline - allowance end as lower_limit,
    case when direction in ('lower', 'range') then baseline + allowance end as upper_limit,
    numerator,
    denominator,
    sample_size,
    status,
    case
        when status not in ('Alert', 'Watch') then null
        when breach > 0 then 'Threshold breach'
        else 'Trend break'
    end as signal,
    case
        when status = 'Alert' and immediate_alert then 'Critical'
        when status in ('Alert', 'Watch') then status
    end as notification,
    case status when 'Alert' then 3 when 'Watch' then 2 when 'On track' then 1 else 0 end
        as severity,
    case when status in ('Alert', 'Watch') then 1 else 0 end as is_exception,
    -- How far beyond the band, in tolerances: ranks exceptions of the same severity.
    case when breach > 0 then breach / nullif(allowance, 0) end as breach_in_tolerances,
    case when period_start = max(period_start) over (partition by component_id) then 1 else 0 end
        as is_latest
from statused
