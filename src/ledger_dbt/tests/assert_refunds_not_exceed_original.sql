-- G3: مجموع الـrefunds المكتملة على أي معاملة ما يتجاوزش مبلغها الأصلي.
-- الـchargebacks مش داخلة هنا (risk event، مش financial event).
with refunds as (
    select
        transaction_id,
        sum(amount) as refunded_total
    from {{ ref('stg_refund') }}
    where status = 'completed'
    group by transaction_id
)

select
    r.transaction_id,
    r.refunded_total,
    t.amount as original_amount
from refunds r
join {{ ref('stg_transaction') }} t
    on t.transaction_id = r.transaction_id
where r.refunded_total > t.amount
