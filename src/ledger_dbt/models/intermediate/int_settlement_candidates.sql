
with card_attempts as (
    select
        transaction_id,
        account_id,
        merchant_id,
        cast(created_at as date) as transaction_date,
        amount,
        status
    from {{ ref('stg_transaction') }}
    where channel = 'card' and direction = 'debit'
),

settlements_agg as (
    select
        transaction_id,
        count(*)            as settlement_count,
        sum(gross_amount)   as settled_gross,
        sum(fee_amount)     as settled_fee,
        sum(settled_amount) as settled_net,
        min(settled_date)   as settled_date
    from {{ ref('stg_settlement') }}
    group by transaction_id
)

select
    c.*,
    coalesce(s.settlement_count, 0) as settlement_count,
    s.settled_gross,
    s.settled_fee,
    s.settled_net,
    s.settled_date,
    datediff('day', c.transaction_date, s.settled_date) as settlement_lag_days
from card_attempts c
left join settlements_agg s on c.transaction_id = s.transaction_id