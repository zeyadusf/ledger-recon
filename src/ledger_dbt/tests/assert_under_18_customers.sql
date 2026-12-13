{{ config(severity='warn') }}
select distinct customer_id, birth_date, joined_at
from {{ ref('dim_customer') }}
where dateadd('year', 18, birth_date) > joined_at
