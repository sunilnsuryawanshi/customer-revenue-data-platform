CREATE TABLE IF NOT EXISTS quality.validation_runs (

    validation_run_id UUID PRIMARY KEY,

    ingestion_id UUID NOT NULL,

    schema_name TEXT NOT NULL,

    schema_version TEXT NOT NULL,

    ruleset_version TEXT NOT NULL,

    execution_status TEXT NOT NULL
        DEFAULT 'RUNNING',

    quality_status TEXT NOT NULL
        DEFAULT 'PENDING',

    records_evaluated BIGINT NOT NULL DEFAULT 0,

    records_accepted BIGINT NOT NULL DEFAULT 0,

    records_rejected BIGINT NOT NULL DEFAULT 0,

    started_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    error_message TEXT,

    CONSTRAINT fk_validation_runs_ingestion
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id),

    CONSTRAINT chk_validation_execution_status
        CHECK (
            execution_status IN (
                'RUNNING',
                'COMPLETED',
                'FAILED'
            )
        ),

    CONSTRAINT chk_validation_quality_status
        CHECK (
            quality_status IN (
                'PENDING',
                'PASSED',
                'PARTIAL',
                'REJECTED_ALL'
            )
        ),

    CONSTRAINT chk_validation_record_counts
        CHECK (
            records_evaluated >= 0
            AND records_accepted >= 0
            AND records_rejected >= 0
            AND records_evaluated =
                records_accepted + records_rejected
        ),

    CONSTRAINT chk_validation_completed_at
        CHECK (
            (execution_status = 'RUNNING' AND completed_at IS NULL)
            OR
            (execution_status IN ('COMPLETED', 'FAILED')
                AND completed_at IS NOT NULL)
        )
);