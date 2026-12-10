-- Who each campaign reached, and whether they responded. Members are person accounts,
-- so ContactId is the account's person contact.
with typed as (
    select
        trim(id) as campaign_member_id,
        {{ sf_text('campaignid') }} as campaign_id,
        {{ sf_text('contactid') }} as contact_id,
        {{ sf_text('status') }} as status,
        {{ sf_flag('hasresponded') }} as has_responded,
        {{ sf_date('firstrespondeddate') }} as responded_on,
        {{ sf_timestamp('createddate') }} as added_at,
        createddate as added_at_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_campaign_member') }}
    where nullif(trim(id), '') is not null
)

select
    campaign_member_id,
    campaign_id,
    contact_id,
    status,
    has_responded,
    responded_on,
    added_at,
    case
        when campaign_id is null then 'campaign id is missing'
        when contact_id is null then 'contact id is missing'
        when added_at is null
            then 'created date is not a date and time: ' || coalesce(added_at_text, '(empty)')
    end as reject_reason,
    source_file,
    loaded_at
from typed
