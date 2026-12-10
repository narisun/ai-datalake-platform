select
    partner_id,
    partner_name,
    program,
    partner_type,
    {{ census_region('state') }} as region,
    state,
    city,
    signed_on
from {{ ref('partner') }}
