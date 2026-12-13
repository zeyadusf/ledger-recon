select
    merchant_id,
    name,
    category,
    governorate
from {{ ref('stg_merchant') }}
