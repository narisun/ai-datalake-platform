-- A gift: a won Opportunity of record type Donation.
select
    opportunity_id as donation_id,
    member_id,
    campaign_id,
    gift_type,
    sales_channel,
    created_at as donated_at,
    amount
from {{ ref('stg_sf_opportunities') }}
where reject_reason is null and record_type = 'Donation' and is_won
