select s.settlement_id, s.gross_amount, t.amount, s.settled_amount, s.fee_amount
from {{ ref('stg_settlement') }} s
join {{ ref('stg_transaction') }} t
    on s.transaction_id = t.transaction_id
where s.gross_amount <> t.amount
   or abs(s.settled_amount - (s.gross_amount - s.fee_amount)) > 0.005
