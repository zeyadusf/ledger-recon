select t.transaction_id, t.created_at, a.opened_at
from {{ ref('stg_transaction') }} t
join {{ ref('stg_account') }} a
    on t.account_id = a.account_id
where t.created_at < a.opened_at
