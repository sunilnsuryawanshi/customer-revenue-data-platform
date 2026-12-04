SELECT
    raw_customer_id,
    customer_id,
    tenure,
    monthly_charges,
    total_charges
FROM {{ ref('stg_telco_customers') }}
WHERE
    tenure < 0
    OR monthly_charges < 0
    OR total_charges < 0