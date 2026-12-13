select h.customer_id, h.valid_from, h.valid_to
from {{ ref('stg_customer_history') }} h
where h.valid_to is not null and h.valid_to <= h.valid_from
union all
select h.customer_id, min(h.valid_from) as valid_from, null as valid_to
from {{ ref('stg_customer_history') }} h
join {{ ref('stg_customer') }} c
    on h.customer_id = c.customer_id
group by h.customer_id, c.joined_at
having min(h.valid_from) <> max(c.joined_at)
