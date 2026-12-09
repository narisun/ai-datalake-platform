-- A partner organization, and when it signed (its won partnership), if it did.
with signed as (
    select member_id as partner_id, min(close_date) as signed_on
    from {{ ref('stg_sf_opportunities') }}
    where reject_reason is null and record_type = 'Partnership' and is_won
    group by member_id
)

select
    p.partner_id,
    p.partner_name,
    p.partner_type,
    p.program,
    p.city,
    p.state,
    s.signed_on
from {{ ref('stg_sf_partners') }} as p
left join signed as s
    on p.partner_id = s.partner_id
where p.reject_reason is null and not p.is_deleted
