SELECT
    account_id,
    balance_date,
    closing_balance,
    extract_date
FROM {{source('raw', 'book_balance')}}
QUALIFY extract_date = MAX(extract_date) OVER ()