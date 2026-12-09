select
    member_id,
    full_name,
    email,
    phone,
    region,
    state,
    city,
    postal_code,
    segment,
    -- Age today, in the bands the membership team reports on.
    case
        when birth_date is null then null
        when date_diff('year', birth_date, current_date) < 18 then '0-17'
        when date_diff('year', birth_date, current_date) < 35 then '18-34'
        when date_diff('year', birth_date, current_date) < 50 then '35-49'
        when date_diff('year', birth_date, current_date) < 65 then '50-64'
        when date_diff('year', birth_date, current_date) < 75 then '65-74'
        when date_diff('year', birth_date, current_date) < 85 then '75-84'
        else '85+'
    end as age_band,
    gender,
    primary_condition,
    preferred_channel,
    member_since,
    birth_date
from {{ ref('member') }}
