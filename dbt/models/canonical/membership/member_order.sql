-- An order is a won Opportunity of record type Order. Lost ones never became orders.
select
    opportunity_id as order_id,
    member_id,
    opportunity_type as order_type,
    sales_channel,
    campaign_id,
    created_at as ordered_at,
    amount,
    promised_on,
    shipped_on,
    delivered_on,
    is_backordered,
    engraving_review_reason
from {{ ref('stg_sf_opportunities') }}
where reject_reason is null and record_type = 'Order' and is_won
