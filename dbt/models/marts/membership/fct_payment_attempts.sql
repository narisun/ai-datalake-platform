select
    payment_attempt_id,
    membership_id,
    member_id,
    attempted_at,
    attempt_number,
    case when attempt_number = 1 then 'First attempt' else 'Retry' end as attempt_kind,
    route,
    payment_method,
    result,
    case when result = 'Approved' then 1 else 0 end as approved,
    decline_reason,
    amount
from {{ ref('payment_attempt') }}
