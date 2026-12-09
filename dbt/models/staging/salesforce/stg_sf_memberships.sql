-- Membership terms (custom object Membership__c): one row per annual term.
with typed as (
    select
        trim(id) as membership_id,
        {{ sf_text('name') }} as membership_number,
        {{ sf_text('account_c') }} as member_id,
        {{ sf_text('plan_c') }} as plan,
        {{ sf_date('start_date_c') }} as starts_on,
        {{ sf_date('end_date_c') }} as ends_on,
        {{ sf_money('annual_fee_c') }} as annual_fee,
        {{ sf_text('status_c') }} as status,
        {{ sf_flag('auto_renew_c') }} as auto_renew,
        {{ sf_text('previous_membership_c') }} as previous_membership_id,
        {{ sf_text('cancellation_reason_c') }} as cancellation_reason,
        {{ sf_date('cancelled_date_c') }} as cancelled_on,
        coalesce({{ sf_text('enrollment_channel_c') }}, 'Direct') as enrollment_channel,
        {{ sf_text('partner_account_c') }} as partner_id,
        coalesce({{ sf_text('funding_source_c') }}, 'Self-paid') as funding_source,
        {{ sf_text('sponsor_program_c') }} as sponsor_program,
        {{ sf_text('renewal_route_c') }} as renewal_route,
        start_date_c as starts_on_text,
        end_date_c as ends_on_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_membership') }}
    where nullif(trim(id), '') is not null
)

select
    membership_id,
    membership_number,
    member_id,
    plan,
    starts_on,
    ends_on,
    annual_fee,
    status,
    auto_renew,
    previous_membership_id,
    cancellation_reason,
    cancelled_on,
    enrollment_channel,
    partner_id,
    funding_source,
    sponsor_program,
    renewal_route,
    case
        when member_id is null then 'account is missing'
        when starts_on is null
            then 'start date is not a date: ' || coalesce(starts_on_text, '(empty)')
        when ends_on is null then 'end date is not a date: ' || coalesce(ends_on_text, '(empty)')
        when ends_on <= starts_on then 'term ends before it starts'
        when annual_fee is null then 'annual fee is not a number'
        when cancelled_on < starts_on then 'cancelled before it started'
    end as reject_reason,
    source_file,
    loaded_at
from typed
