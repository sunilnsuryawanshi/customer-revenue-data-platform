WITH source_data AS (

    SELECT *
    FROM {{ source('raw', 'customers') }}

),

cleaned AS (

    SELECT
        raw_customer_id,
        ingestion_id,

        NULLIF(TRIM("customerID"), '') AS customer_id,
        NULLIF(TRIM(gender), '') AS gender,

        NULLIF(TRIM("SeniorCitizen"), '')::INTEGER AS senior_citizen,

        NULLIF(TRIM("Partner"), '') AS partner,
        NULLIF(TRIM("Dependents"), '') AS dependents,

        NULLIF(TRIM(tenure), '')::INTEGER AS tenure,

        NULLIF(TRIM("PhoneService"), '') AS phone_service,
        NULLIF(TRIM("MultipleLines"), '') AS multiple_lines,
        NULLIF(TRIM("InternetService"), '') AS internet_service,

        NULLIF(TRIM("OnlineSecurity"), '') AS online_security,
        NULLIF(TRIM("OnlineBackup"), '') AS online_backup,
        NULLIF(TRIM("DeviceProtection"), '') AS device_protection,
        NULLIF(TRIM("TechSupport"), '') AS tech_support,
        NULLIF(TRIM("StreamingTV"), '') AS streaming_tv,
        NULLIF(TRIM("StreamingMovies"), '') AS streaming_movies,

        NULLIF(TRIM("Contract"), '') AS contract,
        NULLIF(TRIM("PaperlessBilling"), '') AS paperless_billing,
        NULLIF(TRIM("PaymentMethod"), '') AS payment_method,

        NULLIF(TRIM("MonthlyCharges"), '')::NUMERIC(10, 2)
            AS monthly_charges,

        NULLIF(TRIM("TotalCharges"), '')::NUMERIC(10, 2)
            AS total_charges,

        NULLIF(TRIM("Churn"), '') AS churn,

        ingested_at

    FROM source_data

)

SELECT *
FROM cleaned