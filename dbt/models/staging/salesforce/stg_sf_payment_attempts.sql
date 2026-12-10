-- Renewal payment attempts (custom object Payment_Attempt__c). One renewal obligation
-- (the term that came due) can have several attempts: the first, automatic retries, and
-- one taken by a member service agent (MSA) on a call.
with typed as (
    select
        trim(id) as payment_attempt_id,
        {{ sf_text('membership_c') }} as membership_id,
        {{ sf_text('account_c') }} as member_id,
        try_cast(nullif(trim(attempt_number_c), '') as integer) as attempt_number,
        {{ sf_timestamp('attempt_date_c') }} as attempted_at,
        {{ sf_money('amount_c') }} as amount,
        {{ sf_text('payment_method_c') }} as payment_method,
        {{ sf_text('route_c') }} as route,
        {{ sf_text('result_c') }} as result,
        {{ sf_text('decline_reason_c') }} as decline_reason,
        attempt_date_c as attempted_at_text,
        amount_c as amount_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_payment_attempt') }}
    where nullif(trim(id), '') is not null
)

select
    payment_attempt_id,
    membership_id,
    member_id,
    attempt_number,
    attempted_at,
    amount,
    payment_method,
    route,
    result,
    decline_reason,
    case
        when membership_id is null then 'membership is missing'
        when attempted_at is null
            then 'attempt date is not a date and time: ' || coalesce(attempted_at_text, '(empty)')
        when amount is null then 'amount is not a number: ' || coalesce(amount_text, '(empty)')
        when result not in ('Approved', 'Declined') or result is null
            then 'unknown result: ' || coalesce(result, '(empty)')
    end as reject_reason,
    source_file,
    loaded_at
from typed
