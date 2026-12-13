SELECT
    id AS refund_id,
    transaction_id,
    created_at,
    amount,
    LOWER(TRIM(status)) AS status,
    extract_date
FROM {{ source('raw', 'refund') }}
QUALIFY extract_date = MAX(extract_date) OVER ()
