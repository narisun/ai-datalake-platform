select
    opportunity_id,
    partner_id,
    qualified_at,
    closes_on,
    stage,
    -- 1 won, 0 lost, null while still open.
    case when is_won then 1 when is_closed then 0 end as won,
    contract_value,
    lead_source
from {{ ref('partner_opportunity') }}
