-- Person accounts: one per member or product buyer, from the latest Account export
-- (a full snapshot). Partner organizations are business accounts: stg_sf_partners.
-- Holds personal and health data.
with typed as (
    select
        trim(id) as member_id,
        {{ sf_text('personcontactid') }} as contact_id,
        {{ sf_text('firstname') }} as first_name,
        {{ sf_text('lastname') }} as last_name,
        lower({{ sf_text('personemail') }}) as email,
        {{ sf_text('personmobilephone') }} as phone,
        {{ sf_date('personbirthdate') }} as birth_date,
        {{ sf_text('gender_pc') }} as gender,
        {{ sf_text('billingcity') }} as city,
        upper({{ sf_text('billingstate') }}) as state,
        {{ sf_text('billingpostalcode') }} as postal_code,
        {{ sf_text('billingcountry') }} as country,
        {{ sf_text('member_segment_c') }} as segment,
        {{ sf_text('primary_condition_pc') }} as primary_condition,
        {{ sf_text('preferred_channel_c') }} as preferred_channel,
        {{ sf_timestamp('createddate') }} as created_at,
        {{ sf_flag('isdeleted') }} as is_deleted,
        personbirthdate as birth_date_text,
        createddate as created_at_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_account') }}
    where nullif(trim(id), '') is not null
        and coalesce(lower(trim(ispersonaccount)), 'true') <> 'false'
)

select
    member_id,
    contact_id,
    first_name,
    last_name,
    email,
    phone,
    birth_date,
    gender,
    city,
    state,
    postal_code,
    country,
    segment,
    primary_condition,
    preferred_channel,
    created_at,
    is_deleted,
    case
        when last_name is null then 'last name is missing'
        when contact_id is null then 'person contact id is missing'
        when email is not null and email not like '%_@_%' then 'email is not an address: ' || email
        when birth_date is null and birth_date_text is not null
            then 'birth date is not a date: ' || birth_date_text
        when created_at is null
            then 'created date is not a date and time: ' || coalesce(created_at_text, '(empty)')
    end as reject_reason,
    source_file,
    loaded_at
from typed
