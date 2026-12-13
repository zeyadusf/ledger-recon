select
    t.transaction_id,
    t.account_id,
    t.merchant_id,
    cast(t.created_at as date) as date_day,
    c.customer_key,
    t.created_at,
    t.channel,
    t.direction,
    t.amount,
    t.status,
    t.failure_reason,
    t.balance_after,
    t.channel = 'refund' as is_refund
from {{ ref('stg_transaction') }} t
join {{ ref('stg_account') }} a
    on t.account_id = a.account_id
join {{ ref('dim_customer') }} c
    on a.customer_id = c.customer_id
   and t.created_at >= c.valid_from
   and t.created_at < c.valid_to