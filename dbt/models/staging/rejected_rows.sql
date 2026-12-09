-- Every row that arrived but could not be used, and why. This is the list to send back
-- to whoever supplied the file.
select
    'order' as entity,
    order_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_orders') }}
where reject_reason is not null

union all

select
    'customer' as entity,
    customer_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_customers') }}
where reject_reason is not null

union all

select
    'member' as entity,
    member_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_accounts') }}
where reject_reason is not null

union all

select
    'product' as entity,
    product_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_products') }}
where reject_reason is not null

union all

select
    'campaign' as entity,
    campaign_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_campaigns') }}
where reject_reason is not null

union all

select
    'opportunity' as entity,
    opportunity_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_opportunities') }}
where reject_reason is not null

union all

select
    'order line' as entity,
    order_line_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_opportunity_line_items') }}
where reject_reason is not null

union all

select
    'membership' as entity,
    membership_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_memberships') }}
where reject_reason is not null

union all

select
    'service case' as entity,
    case_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_cases') }}
where reject_reason is not null

union all

select
    'campaign member' as entity,
    campaign_member_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_campaign_members') }}
where reject_reason is not null

union all

select
    'partner' as entity,
    partner_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_partners') }}
where reject_reason is not null

union all

select
    'payment attempt' as entity,
    payment_attempt_id as business_key,
    reject_reason,
    source_file,
    loaded_at
from {{ ref('stg_sf_payment_attempts') }}
where reject_reason is not null
