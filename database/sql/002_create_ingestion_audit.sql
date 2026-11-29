
CREATE TABLE IF NOT EXISTS audit.ingestion_runs (
    ingestion_id UUID PRIMARY KEY
        DEFAULT gen_random_uuid(),

    source_name VARCHAR(100) NOT NULL,
    source_file_name VARCHAR(255) NOT NULL,
    file_checksum VARCHAR(64),

    started_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,

    status VARCHAR(20) NOT NULL
        DEFAULT 'running',

    rows_read BIGINT NOT NULL DEFAULT 0,
    rows_inserted BIGINT NOT NULL DEFAULT 0,
    rows_rejected BIGINT NOT NULL DEFAULT 0,

    error_message TEXT,

    CONSTRAINT chk_ingestion_status
        CHECK (status IN ('running', 'succeeded', 'failed')),

    CONSTRAINT chk_rows_read
        CHECK (rows_read >= 0),

    CONSTRAINT chk_rows_inserted
        CHECK (rows_inserted >= 0),

    CONSTRAINT chk_rows_rejected
        CHECK (rows_rejected >= 0),

    CONSTRAINT chk_ingestion_completion
        CHECK (
            completed_at IS NULL
            OR completed_at >= started_at
        )
);
