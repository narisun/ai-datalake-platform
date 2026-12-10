with terms as (
    select
        m.*,
        -- How the next term came about tells how this one was renewed.
        lead(m.renewal_route) over (partition by m.member_id order by m.starts_on) as next_route
    from {{ ref('membership') }} as m
)

select
    membership_id,
    member_id,
    starts_on,
    ends_on,
    plan,
    status,
    case when auto_renew then 'Yes' else 'No' end as auto_renew,
    cast(row_number() over (partition by member_id order by starts_on) as integer) as term_number,
    case when previous_membership_id is null then 'First term' else 'Later term' end as term_type,
    annual_fee,
    -- 1 if the term was renewed, 0 if it lapsed or was cancelled, null while it is still
    -- running. Its average is the renewal rate of the terms that have come due.
    case
        when status = 'Renewed' then 1
        when status in ('Expired', 'Cancelled') then 0
    end as renewed,
    cancellation_reason,
    cancelled_on,
    enrollment_channel,
    partner_id,
    funding_source,
    case when status = 'Renewed' then coalesce(next_route, 'Unknown') end as renewed_by
from terms
