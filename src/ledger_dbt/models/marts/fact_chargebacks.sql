select
    cb.chargeback_id,
    cb.transaction_id,
    t.account_id,
    cb.opened_at,
    cb.resolved_at,
    cb.amount,
    cb.status,
    cb.resolved_at is null as is_open
from {{ ref('stg_chargeback') }} cb
left join {{ ref('stg_transaction') }} t
    on cb.transaction_id = t.transaction_id
