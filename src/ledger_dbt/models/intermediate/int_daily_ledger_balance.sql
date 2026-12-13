
with days as (
    select account_id, balance_date
    from {{ ref('stg_book_balance') }}
),

last_movement_per_day as (
    select
        account_id,
        cast(created_at as date) as balance_date,
        balance_after
    from {{ ref('stg_transaction') }}
    qualify row_number() over (
        partition by account_id, cast(created_at as date)
        order by created_at desc, transaction_id desc
    ) = 1
)

select
    d.account_id,
    d.balance_date,
    coalesce(
        last_value(m.balance_after ignore nulls) over (
            partition by d.account_id
            order by d.balance_date
            rows between unbounded preceding and current row
        ),
        o.opening_balance
    ) as ledger_closing_balance
from days d
left join last_movement_per_day m
    on d.account_id = m.account_id and d.balance_date = m.balance_date
left join {{ ref('int_account_opening_balance') }} o
    on d.account_id = o.account_id