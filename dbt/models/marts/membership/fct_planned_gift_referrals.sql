select
    referral_id,
    member_id,
    referred_at,
    gift_type,
    source
from {{ ref('planned_gift_referral') }}
