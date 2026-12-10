-- One attempt to collect a renewal payment.
select
    payment_attempt_id,
    membership_id,
    member_id,
    attempt_number,
    attempted_at,
    amount,
    payment_method,
    route,
    result,
    decline_reason
from {{ ref('stg_sf_payment_attempts') }}
where reject_reason is null
