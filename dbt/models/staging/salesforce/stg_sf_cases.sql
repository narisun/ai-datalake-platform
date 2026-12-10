-- Member service cases, emergency calls included.
with typed as (
    select
        trim(id) as case_id,
        {{ sf_text('casenumber') }} as case_number,
        {{ sf_text('accountid') }} as member_id,
        {{ sf_text('type') }} as case_type,
        {{ sf_text('origin') }} as origin,
        {{ sf_text('priority') }} as priority,
        {{ sf_text('status') }} as status,
        {{ sf_flag('isescalated') }} as is_escalated,
        {{ sf_timestamp('createddate') }} as opened_at,
        {{ sf_timestamp('closeddate') }} as closed_at,
        try_cast(nullif(trim(csat_score_c), '') as integer) as csat_score,
        coalesce({{ sf_text('direction_c') }}, 'Inbound') as direction,
        try_cast(nullif(trim(answer_seconds_c), '') as integer) as answer_seconds,
        {{ sf_flag('abandoned_c') }} as is_abandoned,
        try_cast(nullif(trim(handle_minutes_c), '') as double) as handle_minutes,
        case lower(trim(first_contact_resolution_c)) when 'true' then true
            when 'false' then false end as first_contact_resolved,
        try_cast(nullif(trim(qa_score_c), '') as integer) as qa_score,
        try_cast(nullif(trim(info_handoff_seconds_c), '') as integer) as info_handoff_seconds,
        {{ sf_flag('qa_reviewed_c') }} as is_qa_reviewed,
        {{ sf_flag('critical_defect_c') }} as has_critical_defect,
        {{ sf_flag('solicitation_eligible_c') }} as is_solicitation_eligible,
        {{ sf_flag('donation_solicited_c') }} as was_donation_solicited,
        {{ sf_text('related_membership_c') }} as membership_id,
        createddate as opened_at_text,
        closeddate as closed_at_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_case') }}
    where nullif(trim(id), '') is not null
)

select
    case_id,
    case_number,
    member_id,
    case_type,
    origin,
    priority,
    status,
    is_escalated,
    opened_at,
    closed_at,
    csat_score,
    direction,
    answer_seconds,
    is_abandoned,
    handle_minutes,
    first_contact_resolved,
    qa_score,
    info_handoff_seconds,
    is_qa_reviewed,
    has_critical_defect,
    is_solicitation_eligible,
    was_donation_solicited,
    membership_id,
    case
        when member_id is null then 'account id is missing'
        when opened_at is null
            then 'created date is not a date and time: ' || coalesce(opened_at_text, '(empty)')
        when closed_at is null and nullif(trim(closed_at_text), '') is not null
            then 'closed date is not a date and time: ' || closed_at_text
        when closed_at < opened_at then 'case was closed before it was opened'
    end as reject_reason,
    source_file,
    loaded_at
from typed
