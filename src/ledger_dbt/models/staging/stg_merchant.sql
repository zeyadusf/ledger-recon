SELECT
    id                       AS merchant_id,
    LOWER(TRIM(name))        AS name,
    LOWER(TRIM(category))    AS category,
    LOWER(TRIM(governorate)) AS governorate,
    extract_date
FROM {{source('raw', 'merchant')}}
QUALIFY extract_date = MAX(extract_date) OVER ()