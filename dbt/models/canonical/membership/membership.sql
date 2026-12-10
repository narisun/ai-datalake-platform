-- One annual membership term.
select
    membership_id,
    membership_number,
    member_id,
    plan,
    starts_on,
    ends_on,
    annual_fee,
    status,
    auto_renew,
    previous_membership_id,
    cancellation_reason,
    cancelled_on,
    enrollment_channel,
    partner_id,
    funding_source,
    sponsor_program,
    renewal_route
from {{ ref('stg_sf_memberships') }}
where reject_reason is null
