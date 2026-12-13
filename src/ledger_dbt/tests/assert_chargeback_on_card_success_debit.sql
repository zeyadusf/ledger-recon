select cb.chargeback_id, t.channel, t.direction, t.status
from {{ ref('stg_chargeback') }} cb
join {{ ref('stg_transaction') }} t
    on cb.transaction_id = t.transaction_id
where t.channel <> 'card'
   or t.direction <> 'debit'
   or t.status <> 'success'
