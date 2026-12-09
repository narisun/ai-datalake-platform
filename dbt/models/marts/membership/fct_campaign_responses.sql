select
    campaign_member_id,
    campaign_id,
    member_id,
    added_at,
    status,
    case when has_responded then 1 else 0 end as responded,
    responded_on
from {{ ref('campaign_response') }}
