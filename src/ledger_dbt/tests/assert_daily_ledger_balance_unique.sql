-- يفشل لو الـgrain (account_id + balance_date) اتكرر
select account_id, balance_date, count(*) as copies
from {{ ref('int_daily_ledger_balance') }}
group by account_id, balance_date
having count(*) > 1
