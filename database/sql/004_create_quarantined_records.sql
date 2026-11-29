
CREATE TABLE IF NOT EXISTS audit.quarantined_records (

    quarantine_id UUID PRIMARY KEY
        DEFAULT gen_random_uuid(),

    ingestion_id UUID NOT NULL,

    source_row_number BIGINT NOT NULL,

    schema_name VARCHAR(100) NOT NULL,

    schema_version VARCHAR(50) NOT NULL,

    raw_record JSONB NOT NULL,

    validation_issues JSONB NOT NULL,

    rejected_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_quarantined_records_ingestion
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id),

    CONSTRAINT chk_quarantine_source_row
        CHECK (source_row_number > 0),

    CONSTRAINT chk_quarantine_raw_record
        CHECK (jsonb_typeof(raw_record) = 'object'),

    CONSTRAINT chk_quarantine_validation_issues
        CHECK (jsonb_typeof(validation_issues) = 'array'),

    CONSTRAINT uq_quarantined_record_per_ingestion
        UNIQUE (ingestion_id, source_row_number)
);
