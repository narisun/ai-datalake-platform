-- Opportunities, told apart by record type: orders and donations (the account is a
-- member), partnerships (the account is a partner organization) and planned gift
-- referrals.
with typed as (
    select
        trim(id) as opportunity_id,
        {{ sf_text('accountid') }} as member_id,
        {{ sf_text('recordtype_name') }} as record_type,
        {{ sf_text('type') }} as opportunity_type,
        {{ sf_text('stagename') }} as stage,
        {{ sf_flag('iswon') }} as is_won,
        {{ sf_date('closedate') }} as close_date,
        {{ sf_money('amount') }} as amount,
        {{ sf_text('campaignid') }} as campaign_id,
        {{ sf_text('leadsource') }} as lead_source,
        {{ sf_text('sales_channel_c') }} as sales_channel,
        {{ sf_text('gift_type_c') }} as gift_type,
        {{ sf_date('promised_date_c') }} as promised_on,
        {{ sf_date('shipped_date_c') }} as shipped_on,
        {{ sf_date('delivered_date_c') }} as delivered_on,
        {{ sf_flag('backordered_c') }} as is_backordered,
        {{ sf_text('engraving_review_reason_c') }} as engraving_review_reason,
        {{ sf_timestamp('createddate') }} as created_at,
        amount as amount_text,
        createddate as created_at_text,
        _source_file as source_file,
        _loaded_at as loaded_at
    from {{ source('salesforce', 'sf_opportunity') }}
    where nullif(trim(id), '') is not null
)

select
    opportunity_id,
    member_id,
    record_type,
    opportunity_type,
    stage,
    is_won,
    close_date,
    amount,
    campaign_id,
    lead_source,
    sales_channel,
    gift_type,
    promised_on,
    shipped_on,
    delivered_on,
    is_backordered,
    engraving_review_reason,
    created_at,
    case
        when member_id is null then 'account id is missing'
        when record_type not in ('Order', 'Donation', 'Partnership', 'Planned Gift')
            or record_type is null
            then 'unknown record type: ' || coalesce(record_type, '(empty)')
        when amount is null then 'amount is not a number: ' || coalesce(amount_text, '(empty)')
        when created_at is null
            then 'created date is not a date and time: ' || coalesce(created_at_text, '(empty)')
        when delivered_on < shipped_on then 'delivered before it was shipped'
    end as reject_reason,
    source_file,
    loaded_at
from typed
