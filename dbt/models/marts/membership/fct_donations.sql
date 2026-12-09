select
    donation_id,
    member_id,
    campaign_id,
    donated_at,
    gift_type,
    sales_channel,
    amount
from {{ ref('donation') }}
