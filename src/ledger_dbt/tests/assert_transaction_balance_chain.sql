with chained as (
    select
        transaction_id,
        account_id,
        status,
        direction,
        amount,
        balance_after,
        lag(balance_after) over (
            partition by account_id
            order by created_at, transaction_id
        ) as prev_balance
    from {{ ref('stg_transaction') }}
)
select *
from chained
where prev_balance is not null
  and (
        (status = 'success' and direction = 'credit' and balance_after <> prev_balance + amount)
     or (status = 'success' and direction = 'debit'  and balance_after <> prev_balance - amount)
     or (status = 'failed'  and balance_after <> prev_balance)
  )
