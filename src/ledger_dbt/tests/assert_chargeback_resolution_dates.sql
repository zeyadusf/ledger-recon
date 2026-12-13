select chargeback_id, status, opened_at, resolved_at
from {{ ref('stg_chargeback') }}
where (status in ('opened', 'under_review') and resolved_at is not null)
   or (status in ('won', 'lost') and (resolved_at is null or resolved_at < opened_at))
