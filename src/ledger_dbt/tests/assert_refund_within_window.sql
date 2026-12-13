select
    r.refund_id,
    t.created_at as original_at,
    r.created_at as refund_at
from {{ ref('stg_refund') }} r
join {{ ref('stg_transaction') }} t
    on r.transaction_id = t.transaction_id
where datediff('hour', t.created_at, r.created_at) not between 24 and 359
