SELECT 
    id AS customer_id,
    LOWER(TRIM(full_name)) AS full_name,

    CASE
        WHEN LOWER(TRIM(gender)) = 'f' THEN 'female'
        WHEN LOWER(TRIM(gender)) = 'm' THEN 'male'
        ELSE 'unknown'
    END AS gender,

    birth_date,
    LOWER(TRIM(governorate)) AS governorate,
    joined_at,
    extract_date
FROM {{ source('raw', 'customer') }}
QUALIFY extract_date = MAX(extract_date) OVER ()