with refunds as (
    select transaction_id, sum(amount) as refunded_total
    from {{ ref('stg_refund') }}
    where status = 'completed'
    group by transaction_id
)
select r.transaction_id, r.refunded_total, t.amount as original_amount
from refunds r
join {{ ref('stg_transaction') }} t
    on r.transaction_id = t.transaction_id
where r.refunded_total > t.amount
