-- Every live KPI component's value for each complete reporting period: overall ('All')
-- and for each segment of the eight shared dimensions.
select * from {{ ref('kpi_values_grow') }}
union all
select * from {{ ref('kpi_values_retain') }}
union all
select * from {{ ref('kpi_values_serve') }}
union all
select * from {{ ref('kpi_values_donations') }}
