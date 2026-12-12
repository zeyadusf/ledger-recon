SELECT
    id AS settlement_id,
    provider_ref,
    transaction_id,
    gross_amount,
    fee_amount,
    settled_amount,
    settled_date,
    extract_date
FROM {{ source('raw', 'settlement') }}
QUALIFY extract_date = MAX(extract_date) OVER ()

