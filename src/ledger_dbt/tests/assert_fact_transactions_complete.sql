select t.transaction_id
from {{ ref('stg_transaction') }} t
left join {{ ref('fact_transactions') }} f
    on t.transaction_id = f.transaction_id
where f.transaction_id is null
