select
    s.settlement_id,
    s.provider_ref,
    s.transaction_id,
    s.gross_amount,
    s.fee_amount,
    s.settled_amount,
    s.settled_date,
    datediff('day', cast(t.created_at as date), s.settled_date) as settlement_lag_days,
    s.fee_amount / nullif(s.gross_amount, 0) as fee_rate
from {{ ref('stg_settlement') }} s
left join {{ ref('stg_transaction') }} t
    on s.transaction_id = t.transaction_id
