select
    campaign_id,
    campaign_name,
    channel_group,
    campaign_type,
    goal,
    status,
    start_date,
    end_date,
    budgeted_cost,
    actual_cost
from {{ ref('campaign') }}
