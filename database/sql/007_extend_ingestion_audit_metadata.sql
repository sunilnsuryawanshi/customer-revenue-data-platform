BEGIN;

-- 1. Add ingestion identity and retry metadata.
ALTER TABLE audit.ingestion_runs
    ADD COLUMN correlation_id UUID NOT NULL DEFAULT gen_random_uuid(),
    ADD COLUMN retry_of_ingestion_id UUID,
    ADD COLUMN attempt_number INTEGER NOT NULL DEFAULT 1;


-- 2. Add worker activity and error metadata.
ALTER TABLE audit.ingestion_runs
    ADD COLUMN worker_id VARCHAR(100),
    ADD COLUMN last_activity_at TIMESTAMPTZ,
    ADD COLUMN error_code VARCHAR(100),
    ADD COLUMN next_retry_at TIMESTAMPTZ;


-- 3. Add configuration and schema version metadata.
ALTER TABLE audit.ingestion_runs
    ADD COLUMN config_version VARCHAR(50),
    ADD COLUMN config_checksum VARCHAR(64),
    ADD COLUMN source_config_ref VARCHAR(255),
    ADD COLUMN schema_name VARCHAR(100),
    ADD COLUMN schema_version VARCHAR(50);


-- 4. Backfill historical activity timestamp.
UPDATE audit.ingestion_runs
SET last_activity_at = started_at
WHERE last_activity_at IS NULL;

ALTER TABLE audit.ingestion_runs
    ALTER COLUMN last_activity_at SET NOT NULL;


-- 5. Enforce SHA256 checksum availability and format.
ALTER TABLE audit.ingestion_runs
    ALTER COLUMN file_checksum SET NOT NULL;

ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_file_checksum
    CHECK (file_checksum ~ '^[0-9a-fA-F]{64}$');

ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_config_checksum
    CHECK (
        config_checksum IS NULL
        OR config_checksum ~ '^[0-9a-fA-F]{64}$'
    );

-- 6. Validate attempt numbering and prevent self-referencing retries.
ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_attempt_number
    CHECK (attempt_number >= 1);

ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_retry_sequence
    CHECK (
        (attempt_number = 1 AND retry_of_ingestion_id IS NULL)
        OR
        (
            attempt_number > 1
            AND retry_of_ingestion_id IS NOT NULL
            AND retry_of_ingestion_id <> ingestion_id
        )
    );


-- 7. Ensure one attempt number per ingestion request.
ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT uq_ingestion_correlation_attempt
    UNIQUE (correlation_id, attempt_number);

-- 8. Link retry attempts to their previous attempts.
ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT fk_ingestion_retry_parent
    FOREIGN KEY (retry_of_ingestion_id)
    REFERENCES audit.ingestion_runs (ingestion_id)
    ON DELETE RESTRICT;

-- 9. Enforce activity timestamp validity.
ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_last_activity
    CHECK (last_activity_at >= started_at);


-- 10. Enforce ingestion lifecycle completion.
ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_lifecycle_completion
    CHECK (
        (status = 'running' AND completed_at IS NULL)
        OR
        (
            status IN ('succeeded', 'failed', 'skipped')
            AND completed_at IS NOT NULL
        )
    );


-- 11. Retry scheduling is allowed only for failed attempts,
--     and the scheduled retry cannot precede attempt completion.
ALTER TABLE audit.ingestion_runs
    ADD CONSTRAINT chk_ingestion_next_retry
    CHECK (
        next_retry_at IS NULL
        OR (
            status = 'failed'
            AND next_retry_at >= completed_at
        )
    );

COMMIT;