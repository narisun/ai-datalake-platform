-- What the KPIs need to know about each person to place them in the shared dimensions:
-- where they live, how they first came, through which partner, and their value band.
with first_terms as (
    select
        member_id,
        min(starts_on) as first_plan_on,
        min_by(enrollment_channel, starts_on) as first_enrollment_channel,
        min_by(partner_id, starts_on) as first_partner_id
    from {{ ref('membership') }}
    group by member_id
),

spend as (
    select member_id, sum(amount) as lifetime_spend
    from {{ ref('member_order') }}
    group by member_id
)

select
    m.member_id,
    coalesce(m.region, 'Unknown') as region,
    case
        when t.member_id is null then 'Product purchaser'
        when t.first_enrollment_channel = 'Partner' then 'Partner-enrolled member'
        else 'Direct member'
    end as member_type,
    coalesce({{ kpi_channel('m.preferred_channel') }}, 'Unknown') as acquisition_channel,
    coalesce(p.program, 'Direct') as partner_program,
    case
        when coalesce(s.lifetime_spend, 0) < 100 then 'Under $100'
        when s.lifetime_spend < 250 then '$100 to $249'
        when s.lifetime_spend < 500 then '$250 to $499'
        else '$500 and over'
    end as value_band,
    t.first_plan_on
from {{ ref('member') }} as m
left join first_terms as t
    on m.member_id = t.member_id
left join {{ ref('partner') }} as p
    on t.first_partner_id = p.partner_id
left join spend as s
    on m.member_id = s.member_id
