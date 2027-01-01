CREATE TABLE IF NOT EXISTS quality.record_quality_results (

    result_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    validation_run_id UUID NOT NULL,

    record_id BIGINT NOT NULL,

    outcome TEXT NOT NULL,

    validated_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_record_quality_validation_run
        FOREIGN KEY (validation_run_id)
        REFERENCES quality.validation_runs (validation_run_id),

    CONSTRAINT fk_record_quality_source_record
        FOREIGN KEY (record_id)
        REFERENCES bronze.source_records (record_id),

    CONSTRAINT chk_record_quality_outcome
        CHECK (outcome IN ('ACCEPTED', 'REJECTED')),

    CONSTRAINT uq_record_quality_per_validation
        UNIQUE (validation_run_id, record_id)
);