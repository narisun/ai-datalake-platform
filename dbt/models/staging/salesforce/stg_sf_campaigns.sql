-- Marketing and fundraising campaigns, from the latest Campaign export.
with typed as (
    select
        trim(id) as campaign_id,
        {{ sf_text('name') }} as campaign_name,
        {{ sf_text('type') }} as campaign_type,
        {{ sf_text('goal_c') }} as goal,
        {{ sf_text('status') }} as status,
        {{ sf_date('startdate') }} as start_date,
        {{ sf_date('enddate') }} as end_date,
        {{ sf_money('budgetedcost') }} as budgeted_cost,
        {{ sf_money('actualcost') }} as actual_cost,
        startdate as start_date_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_campaign') }}
    where nullif(trim(id), '') is not null
)

select
    campaign_id,
    campaign_name,
    campaign_type,
    goal,
    status,
    start_date,
    end_date,
    budgeted_cost,
    actual_cost,
    case
        when campaign_name is null then 'name is missing'
        when start_date is null
            then 'start date is not a date: ' || coalesce(start_date_text, '(empty)')
    end as reject_reason,
    source_file,
    loaded_at
from typed
