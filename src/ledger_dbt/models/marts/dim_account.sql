select
    account_id,
    customer_id,
    account_type,
    currency,
    status,
    opened_at
from {{ ref('stg_account') }}