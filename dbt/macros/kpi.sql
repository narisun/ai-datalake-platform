{#
  KPI calculation. A KPI component is computed from rows of evidence ("events"), each
  with the date it counts on, a numerator, a denominator and the member it concerns.
  kpi() turns events into one value per reporting period, overall and for each segment
  of the eight shared dimensions in the MAF KPI framework, in one pass (grouping sets).

    with renewals as (
        select {{ kpi_event('ends_on', 'member_id', num='renewed') }}
        from {{ ref('fct_memberships') }} where renewed is not null
    )
    {{ kpi('R2.rate', 'W', 'rate', 'renewals') }}

  The dimensions of an event come from its member, as they were on the event date
  (kpi_member_context, kpi_member_terms), unless the event names them itself. A
  dimension that does not apply to a KPI is 'n/a' and produces no segments.
#}

{% macro kpi_dimensions() %}
    {{ return([
        ('Member type', 'd_member_type'),
        ('Plan and funding', 'd_funding'),
        ('Lifecycle', 'd_lifecycle'),
        ('Channel', 'd_channel'),
        ('Product', 'd_product'),
        ('Geography', 'd_geography'),
        ('Partner and program', 'd_partner'),
        ('Engagement and value', 'd_value'),
    ]) }}
{% endmacro %}

{% macro kpi_as_of() -%}
    {{ var('kpi_as_of', 'current_date') }}
{%- endmacro %}

{# The select list of one event. `only` lists the dimensions that apply; the others
   are 'n/a'. Any dimension may be given; the rest come from the member. #}
{% macro kpi_event(
    on, member='null', num='1', den='1', key='null', only=none,
    member_type='null', funding='null', lifecycle='null', channel='null',
    product='null', geography='null', partner='null', value='null'
) -%}
    {%- set given = {
        'member_type': member_type, 'funding': funding, 'lifecycle': lifecycle,
        'channel': channel, 'product': product, 'geography': geography,
        'partner': partner, 'value': value,
    } -%}
    cast({{ on }} as date) as occurred_on,
    cast({{ member }} as varchar) as member_id,
    cast({{ num }} as double) as num,
    cast({{ den }} as double) as den,
    cast({{ key }} as varchar) as k
    {%- for name, expression in given.items() %},
    cast({{ "'n/a'" if only is not none and name not in only else expression }} as varchar) as o_{{ name }}
    {%- endfor %}
{%- endmacro %}

{# Shared dimension values for a channel, so every KPI uses the same few segments. #}
{% macro kpi_channel(column) -%}
    case
        when {{ column }} is null then null
        when {{ column }} in ('Web', 'Email', 'Paid Social', 'Paid Search', 'Webinar') then 'Web'
        when {{ column }} = 'Phone' then 'Phone'
        when {{ column }} = 'Direct Mail' then 'Mail'
        when {{ column }} in (
            'Pharmacy partner', 'Physician referral', 'Partner program', 'Partners',
            'Referral Program', 'Partnerships'
        ) then 'Partner and referral'
        else 'Other'
    end
{%- endmacro %}

{# The product dimension: the category of a medical ID, or the kind of other item. #}
{% macro kpi_product(family, category) -%}
    case
        when {{ family }} = 'Medical IDs' and {{ category }} in ('Bracelet', 'Necklace', 'Watch band')
            then {{ category }}
        when {{ family }} = 'Medical IDs' then 'Other ID'
        when {{ family }} = 'Memberships' then 'Plans'
        when {{ family }} is null then null
        else 'Accessories and services'
    end
{%- endmacro %}

{# Events with every dimension resolved, and the reporting period they fall in. #}
{% macro kpi_context(events, unit) -%}
    (
        select
            date_trunc('{{ unit }}', e.occurred_on) as period_start,
            e.num,
            e.den,
            e.k,
            {%- for name, missing in [
                ('member_type', 'c.member_type'),
                ('funding', "coalesce(t.funding_source, 'No active plan')"),
                ('lifecycle', "case
                    when c.first_plan_on is null or e.occurred_on < c.first_plan_on then 'No plan yet'
                    when date_diff('year', c.first_plan_on, e.occurred_on) = 0 then 'First year'
                    when date_diff('year', c.first_plan_on, e.occurred_on) < 3 then '2-3 years'
                    else '4+ years'
                end"),
                ('channel', 'c.acquisition_channel'),
                ('product', "'n/a'"),
                ('geography', 'c.region'),
                ('partner', 'c.partner_program'),
                ('value', 'c.value_band'),
            ] %}
            coalesce(
                e.o_{{ name }},
                case when e.member_id is null then 'n/a' else {{ missing }} end,
                'Unknown'
            ) as d_{{ name }}{{ ',' if not loop.last }}
            {%- endfor %}
        from {{ events }} as e
        left join {{ ref('kpi_member_context') }} as c
            on e.member_id = c.member_id
        left join {{ ref('kpi_member_terms') }} as t
            on e.member_id = t.member_id
            and e.o_funding is null
            and e.occurred_on >= t.starts_on
            and e.occurred_on < t.covered_until
    )
{%- endmacro %}

{% macro kpi_aggregate(agg) -%}
    {%- if agg in ('sum', 'running') -%}
        sum(num) as value, sum(num) as numerator, cast(null as double) as denominator,
        count(*) as sample_size
    {%- elif agg == 'rate' -%}
        sum(num) / nullif(sum(den), 0) as value, sum(num) as numerator,
        sum(den) as denominator, count_if(den > 0) as sample_size
    {%- elif agg == 'mean' -%}
        avg(num) as value, sum(num) as numerator, cast(count(num) as double) as denominator,
        count(num) as sample_size
    {%- elif agg == 'p95' -%}
        approx_percentile(num, 0.95) as value, cast(null as double) as numerator,
        cast(null as double) as denominator, count(num) as sample_size
    {%- elif agg == 'median' -%}
        approx_percentile(num, 0.5) as value, cast(null as double) as numerator,
        cast(null as double) as denominator, count(num) as sample_size
    {%- elif agg == 'distinct' -%}
        cast(count(distinct k) as double) as value, cast(count(distinct k) as double) as numerator,
        cast(null as double) as denominator, count(distinct k) as sample_size
    {%- elif agg == 'distinct_rate' -%}
        cast(count(distinct case when num > 0 then k end) as double)
            / nullif(count(distinct k), 0) as value,
        cast(count(distinct case when num > 0 then k end) as double) as numerator,
        cast(count(distinct k) as double) as denominator, count(distinct k) as sample_size
    {%- else -%}
        {{ exceptions.raise_compiler_error('unknown KPI aggregation ' ~ agg) }}
    {%- endif -%}
{%- endmacro %}

{#
  One component's values: (component_id, grain, period_start, dimension, segment, value,
  numerator, denominator, sample_size). Only complete periods are kept. agg is one of
  sum, rate, mean, p95, median, distinct, distinct_rate, or running (a stock built from
  +1/-1 changes, such as members with an active plan at the end of each period).
#}
{% macro kpi(component, grain, agg, events) -%}
    {%- set unit = {'W': 'week', 'M': 'month', 'Q': 'quarter'}[grain] -%}
    {%- set dims = kpi_dimensions() -%}
    select
        '{{ component }}' as component_id,
        '{{ grain }}' as grain,
        period_start,
        dimension,
        segment,
        cast(value as double) as value,
        cast(numerator as double) as numerator,
        cast(denominator as double) as denominator,
        cast(sample_size as bigint) as sample_size
    from (
        select
            period_start,
            dimension,
            segment,
            {%- if agg == 'running' %}
            sum(value) over (
                partition by dimension, segment order by period_start
                rows between unbounded preceding and current row
            ) as value,
            sum(value) over (
                partition by dimension, segment order by period_start
                rows between unbounded preceding and current row
            ) as numerator,
            denominator,
            sum(value) over (
                partition by dimension, segment order by period_start
                rows between unbounded preceding and current row
            ) as sample_size
            {%- else %}
            value,
            numerator,
            denominator,
            sample_size
            {%- endif %}
        from (
            select
                period_start,
                case
                    {%- for label, column in dims %}
                    when grouping({{ column }}) = 0 then '{{ label }}'
                    {%- endfor %}
                    else 'All'
                end as dimension,
                case
                    {%- for label, column in dims %}
                    when grouping({{ column }}) = 0 then {{ column }}
                    {%- endfor %}
                    else 'All'
                end as segment,
                {{ kpi_aggregate(agg) }}
            from {{ kpi_context(events, unit) }} as x
            group by grouping sets (
                (period_start)
                {%- for label, column in dims %},
                (period_start, {{ column }})
                {%- endfor %}
            )
        ) as grouped
        where segment <> 'n/a'
    ) as valued
    where period_start >= date '2021-01-01'
        and date_add('{{ unit }}', 1, period_start) <= {{ kpi_as_of() }}
{%- endmacro %}
