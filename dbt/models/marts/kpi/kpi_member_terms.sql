-- Membership terms with the day coverage really ended (a cancellation ends it early) and
-- the start of the member's next term, for "active on a date" and renewal questions.
select
    membership_id,
    member_id,
    starts_on,
    ends_on,
    coalesce(least(cancelled_on, ends_on), ends_on) as covered_until,
    cast(row_number() over (partition by member_id order by starts_on) as integer) as term_number,
    lead(starts_on) over (partition by member_id order by starts_on) as next_starts_on,
    lead(renewal_route) over (partition by member_id order by starts_on) as next_renewal_route,
    plan,
    annual_fee,
    status,
    auto_renew,
    funding_source,
    enrollment_channel,
    partner_id,
    renewal_route,
    cancellation_reason,
    cancelled_on
from {{ ref('membership') }}
