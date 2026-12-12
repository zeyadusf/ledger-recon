SELECT
    id                        AS account_id,
    customer_id,
    LOWER(TRIM(account_type)) AS account_type,
    UPPER(TRIM(currency))     AS currency, 
    LOWER(TRIM(status))       AS status,
    opened_at ,
    extract_date
FROM {{source('raw', 'account')}}
QUALIFY extract_date = MAX(extract_date) OVER ()


