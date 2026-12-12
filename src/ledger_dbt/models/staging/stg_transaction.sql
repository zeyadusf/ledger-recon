select
    id                          AS transaction_id,
    account_id,
    merchant_id,
    created_at,
    LOWER(TRIM(direction))      AS direction,
    LOWER(TRIM(channel))        AS channel,
    amount,
    LOWER(TRIM(status))         AS status,
    LOWER(TRIM(failure_reason)) as failure_reason,
    balance_after,
    extract_date
from {{ source('raw', 'transaction') }}
qualify extract_date = max(extract_date) over ()