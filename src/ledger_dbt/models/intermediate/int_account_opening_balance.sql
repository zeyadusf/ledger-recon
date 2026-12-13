-- first transaction for each account 
with first_movement as (
    select
        account_id,
        status,
        direction,
        amount,
        balance_after
    from {{ ref('stg_transaction') }}
    qualify row_number() over (
        partition by account_id
        order by created_at, transaction_id
    ) = 1
),
-- calc dirction
derived as (
    select
        account_id,
        balance_after -
            case
                when status = 'success' and direction = 'credit' then amount
                when status = 'success' and direction = 'debit'  then -amount
                else 0
            end as opening_balance,
        'first_transaction' as source
    from first_movement
),
-- 
no_movements as (
    select
        b.account_id,
        b.closing_balance as opening_balance,
        'book_balance_no_movements' as source
    from {{ ref('stg_book_balance') }} b
    where b.account_id not in (select account_id from {{ ref('stg_transaction') }})
    qualify row_number() over (partition by b.account_id order by b.balance_date) = 1
)

select * from derived
union all
select * from no_movements