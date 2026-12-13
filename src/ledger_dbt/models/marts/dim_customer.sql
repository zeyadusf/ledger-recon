-- scd so surrkey
select
    {{ dbt_utils.generate_surrogate_key(['h.customer_id', 'h.valid_from']) }} as customer_key,
    h.customer_id,
    c.gender,
    c.birth_date,
    c.governorate,
    c.joined_at,
    h.segment,
    h.kyc_status,
    h.risk_level,
    h.valid_from,
    coalesce(h.valid_to, cast('9999-12-31' as timestamp)) as valid_to,
    h.valid_to is null as is_current
from {{ ref('stg_customer_history') }} h
join {{ ref('stg_customer') }} c
    on h.customer_id = c.customer_id