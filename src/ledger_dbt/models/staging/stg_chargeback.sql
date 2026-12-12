SELECT
  id AS chargeback_id,
  transaction_id,
  opened_at,
  resolved_at,
  amount,
  LOWER(TRIM(status)) AS status,
  extract_date

FROM {{ source('raw', 'chargeback') }}
QUALIFY extract_date = MAX(extract_date) OVER ()
