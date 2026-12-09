select
    campaign_id,
    campaign_name,
    campaign_type,
    case
        when campaign_type in ('Email', 'Paid Social', 'Paid Search', 'Webinar') then 'Digital'
        when campaign_type in ('Direct Mail') then 'Offline'
        when campaign_type in ('Partners', 'Referral Program') then 'Partner'
        else 'Other'
    end as channel_group,
    goal,
    status,
    start_date,
    end_date,
    budgeted_cost,
    actual_cost
from {{ ref('stg_sf_campaigns') }}
where reject_reason is null
