SELECT
    customer_id,

    -- Customer demographics
    gender,
    senior_citizen,
    partner,
    dependents,

    -- Phone services
    phone_service,
    multiple_lines,

    -- Internet services
    internet_service,
    online_security,
    online_backup,
    device_protection,
    tech_support,
    streaming_tv,
    streaming_movies,

    -- Contract and billing preferences
    contract,
    paperless_billing,
    payment_method

FROM {{ ref('stg_telco_customers') }}