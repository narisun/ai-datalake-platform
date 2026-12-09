-- A legacy or bequest gift a member mentioned, referred to the philanthropy team.
select
    opportunity_id as referral_id,
    member_id,
    created_at as referred_at,
    gift_type,
    lead_source as source
from {{ ref('stg_sf_opportunities') }}
where reject_reason is null and record_type = 'Planned Gift'
