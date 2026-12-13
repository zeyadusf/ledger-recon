select
    b.account_id,
    b.balance_date,
    l.ledger_closing_balance,
    b.closing_balance                            as book_closing_balance,
    b.closing_balance - l.ledger_closing_balance as difference,
    case
        when abs(b.closing_balance - l.ledger_closing_balance) < 0.005 then 'match'
        else 'mismatch'
    end                                          as recon_status,
    b.closing_balance < 0                        as is_book_negative
from {{ ref('stg_book_balance') }} b
join {{ ref('int_daily_ledger_balance') }} l
    on b.account_id = l.account_id
   and b.balance_date = l.balance_date
