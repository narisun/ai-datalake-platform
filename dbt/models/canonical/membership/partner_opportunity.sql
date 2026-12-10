-- The partnership pipeline: one opportunity per organization pitched.
select
    opportunity_id,
    member_id as partner_id,
    stage,
    is_won,
    stage in ('Closed Won', 'Closed Lost') as is_closed,
    created_at as qualified_at,
    close_date as closes_on,
    amount as contract_value,
    lead_source
from {{ ref('stg_sf_opportunities') }}
where reject_reason is null and record_type = 'Partnership'
