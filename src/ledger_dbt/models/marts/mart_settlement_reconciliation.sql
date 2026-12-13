
select
    transaction_id,
    account_id,
    merchant_id,
    transaction_date,
    amount,
    status,
    settlement_count,
    settled_gross,
    settled_net,
    settlement_lag_days,
    case
        when status = 'failed' and settlement_count = 0 then 'failed_not_settled'
        when status = 'failed' and settlement_count > 0 then 'failed_but_settled'
        when status = 'success' and settlement_count = 0 then 'missing_settlement'
        when settlement_count > 1 then 'duplicate_settlement'
        when settled_gross <> amount then 'amount_mismatch'
        when settlement_lag_days > 2 then 'late_settlement'
        when settlement_lag_days in (1, 2) then 'matched'
        else 'unclassified'
    end as recon_status
from {{ ref('int_settlement_candidates') }}
