-- Campaign members are contacts; members are person accounts, so the account is found
-- through its person contact. A contact with no member keeps a null member_id.
select
    cm.campaign_member_id,
    cm.campaign_id,
    m.member_id,
    cm.status,
    cm.has_responded,
    cm.added_at,
    cm.responded_on
from {{ ref('stg_sf_campaign_members') }} as cm
left join {{ ref('member') }} as m
    on cm.contact_id = m.contact_id
where cm.reject_reason is null
