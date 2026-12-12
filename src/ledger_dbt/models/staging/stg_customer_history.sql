SELECT
    customer_id ,
    valid_from,
    valid_to,
    LOWER(TRIM(SEGMENT)) as segment ,
    LOWER(TRIM(kyc_status)) as kyc_status ,
    LOWER(TRIM(risk_level)) as risk_level ,
    extract_date
FROM {{source('raw', 'customer_history')}}
QUALIFY extract_date = MAX(extract_date) OVER ()