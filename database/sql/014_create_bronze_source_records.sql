
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS quality;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.source_records (

    record_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    ingestion_id UUID NOT NULL,

    source_record_number BIGINT NOT NULL,

    raw_data JSONB NOT NULL,

    ingested_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_bronze_source_records_ingestion
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id),

    CONSTRAINT chk_bronze_source_record_number
        CHECK (source_record_number > 0),

    CONSTRAINT chk_bronze_raw_data_object
        CHECK (jsonb_typeof(raw_data) = 'object'),

    CONSTRAINT uq_bronze_source_record_per_ingestion
        UNIQUE (ingestion_id, source_record_number)
);
