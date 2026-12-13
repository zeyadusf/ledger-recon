select a.account_id, a.opened_at, c.joined_at
from {{ ref('stg_account') }} a
join {{ ref('stg_customer') }} c
    on a.customer_id = c.customer_id
where a.opened_at < c.joined_at
