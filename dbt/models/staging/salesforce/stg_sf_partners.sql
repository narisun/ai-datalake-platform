-- Partner organizations: business accounts of record type Partner Organization, that
-- enrol, fund or sponsor members. Prospects that never signed are here too.
with typed as (
    select
        trim(id) as partner_id,
        {{ sf_text('name') }} as partner_name,
        {{ sf_text('partner_type_c') }} as partner_type,
        {{ sf_text('partner_program_c') }} as program,
        {{ sf_text('billingcity') }} as city,
        upper({{ sf_text('billingstate') }}) as state,
        {{ sf_timestamp('createddate') }} as created_at,
        {{ sf_flag('isdeleted') }} as is_deleted,
        createddate as created_at_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_account') }}
    where nullif(trim(id), '') is not null
        and lower(trim(ispersonaccount)) = 'false'
)

select
    partner_id,
    partner_name,
    partner_type,
    program,
    city,
    state,
    created_at,
    is_deleted,
    case
        when partner_name is null then 'name is missing'
        when program is null then 'partner program is missing'
        when created_at is null
            then 'created date is not a date and time: ' || coalesce(created_at_text, '(empty)')
    end as reject_reason,
    source_file,
    loaded_at
from typed
