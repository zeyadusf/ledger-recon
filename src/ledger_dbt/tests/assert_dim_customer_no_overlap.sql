select a.customer_key
from {{ ref('dim_customer') }} a
join {{ ref('dim_customer') }} b
    on a.customer_id = b.customer_id
   and a.customer_key <> b.customer_key
   and a.valid_from < b.valid_to
   and b.valid_from < a.valid_to
