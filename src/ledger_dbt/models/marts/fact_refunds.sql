select
    r.refund_id,
    r.transaction_id,
    t.account_id,
    t.merchant_id,
    r.created_at as refund_at,
    r.amount,
    r.status
from {{ ref('stg_refund') }} r
join {{ ref('stg_transaction') }} t
    on r.transaction_id = t.transaction_id
