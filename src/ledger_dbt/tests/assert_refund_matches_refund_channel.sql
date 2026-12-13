with refunds as (
    select
        r.refund_id,
        t.account_id,
        r.amount,
        cast(r.created_at as date) as refund_date
    from {{ ref('stg_refund') }} r
    join {{ ref('stg_transaction') }} t
        on r.transaction_id = t.transaction_id
    where r.status = 'completed'
),
refund_rows as (
    select
        transaction_id,
        account_id,
        amount,
        cast(created_at as date) as refund_date
    from {{ ref('stg_transaction') }}
    where channel = 'refund'
      and status = 'success'
)
select 'refund_without_row' as issue, r.refund_id as ref_id
from refunds r
left join refund_rows x
    on x.account_id = r.account_id and x.amount = r.amount and x.refund_date = r.refund_date
where x.transaction_id is null
union all
select 'row_without_refund' as issue, x.transaction_id as ref_id
from refund_rows x
left join refunds r
    on x.account_id = r.account_id and x.amount = r.amount and x.refund_date = r.refund_date
where r.refund_id is null
