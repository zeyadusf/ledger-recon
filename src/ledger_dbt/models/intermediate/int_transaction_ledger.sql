select
    transaction_id,
    account_id,
    created_at,
    channel,
    direction,
    amount,
    case when direction = 'credit' then amount else -amount end as signed_amount,
    balance_after
from {{ ref('stg_transaction') }}
where status = 'success'
