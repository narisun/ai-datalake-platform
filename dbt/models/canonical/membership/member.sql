-- A member: a person with a MedicAlert-style membership, past or present.
select
    member_id,
    contact_id,
    first_name || ' ' || last_name as full_name,
    email,
    phone,
    birth_date,
    gender,
    city,
    state,
    -- US Census Bureau regions.
    case
        when state in ('CT', 'ME', 'MA', 'NH', 'RI', 'VT', 'NJ', 'NY', 'PA') then 'Northeast'
        when state in ('IL', 'IN', 'MI', 'OH', 'WI', 'IA', 'KS', 'MN', 'MO', 'NE', 'ND', 'SD')
            then 'Midwest'
        when state in (
            'DE', 'DC', 'FL', 'GA', 'MD', 'NC', 'SC', 'VA', 'WV', 'AL', 'KY', 'MS', 'TN',
            'AR', 'LA', 'OK', 'TX'
        ) then 'South'
        when state in (
            'AZ', 'CO', 'ID', 'MT', 'NV', 'NM', 'UT', 'WY', 'AK', 'CA', 'HI', 'OR', 'WA'
        ) then 'West'
    end as region,
    postal_code,
    segment,
    primary_condition,
    preferred_channel,
    created_at as member_since
from {{ ref('stg_sf_accounts') }}
where reject_reason is null and not is_deleted
