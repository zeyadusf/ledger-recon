-- حارس: أي تاريخ معاملة لازم يكون موجود في dim_date
select distinct cast(t.created_at as date) as missing_date
from {{ ref('stg_transaction') }} t
left join {{ ref('dim_date') }} d
    on cast(t.created_at as date) = d.date_day
where d.date_day is null
