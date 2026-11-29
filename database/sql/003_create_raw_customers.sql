
CREATE TABLE IF NOT EXISTS raw.customers (

    raw_customer_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    ingestion_id UUID NOT NULL,

    "customerID" TEXT NOT NULL,
    "gender" TEXT,
    "SeniorCitizen" TEXT,
    "Partner" TEXT,
    "Dependents" TEXT,
    "tenure" TEXT,
    "PhoneService" TEXT,
    "MultipleLines" TEXT,
    "InternetService" TEXT,
    "OnlineSecurity" TEXT,
    "OnlineBackup" TEXT,
    "DeviceProtection" TEXT,
    "TechSupport" TEXT,
    "StreamingTV" TEXT,
    "StreamingMovies" TEXT,
    "Contract" TEXT,
    "PaperlessBilling" TEXT,
    "PaymentMethod" TEXT,
    "MonthlyCharges" TEXT,
    "TotalCharges" TEXT,
    "Churn" TEXT,

    ingested_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_raw_customers_ingestion
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id),

    CONSTRAINT uq_raw_customer_per_ingestion
        UNIQUE (ingestion_id, "customerID")
);
