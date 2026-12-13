select customer_id, count(*) as open_rows
from {{ ref('stg_customer_history') }}
where valid_to is null
group by customer_id
having count(*) <> 1
