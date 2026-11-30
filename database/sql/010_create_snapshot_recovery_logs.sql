
BEGIN;

-- ============================================================
-- Snapshot recovery audit history
-- ============================================================

CREATE TABLE audit.snapshot_recovery_logs (
    recovery_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    snapshot_id UUID NOT NULL,

    recovery_worker_id VARCHAR(100) NOT NULL,

    attempt_number INTEGER NOT NULL,

    recovery_lease_generation BIGINT NOT NULL,

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    status VARCHAR(20) NOT NULL DEFAULT 'running',

    error_message TEXT,

    -- --------------------------------------------------------
    -- Constraints
    -- --------------------------------------------------------

    CONSTRAINT fk_snapshot_recovery_snapshot
        FOREIGN KEY (snapshot_id)
        REFERENCES audit.ingestion_snapshots (snapshot_id)
        ON DELETE RESTRICT,

    CONSTRAINT uq_snapshot_recovery_attempt
        UNIQUE (snapshot_id, attempt_number),

    CONSTRAINT chk_snapshot_recovery_attempt_number
        CHECK (attempt_number >= 1),

    CONSTRAINT chk_snapshot_recovery_generation
        CHECK (recovery_lease_generation >= 0),

    CONSTRAINT chk_snapshot_recovery_status
        CHECK (
            status IN (
                'running',
                'succeeded',
                'failed',
                'skipped'
            )
        ),

    CONSTRAINT chk_snapshot_recovery_lifecycle
        CHECK (
            (
                status = 'running'
                AND completed_at IS NULL
            )
            OR
            (
                status IN ('succeeded', 'failed', 'skipped')
                AND completed_at IS NOT NULL
                AND completed_at >= started_at
            )
        ),

    CONSTRAINT chk_snapshot_recovery_error
        CHECK (
            status <> 'failed'
            OR (
                error_message IS NOT NULL
                AND BTRIM(error_message) <> ''
            )
        )
);

-- Efficiently retrieve recovery history for a snapshot.
CREATE INDEX idx_snapshot_recovery_logs_snapshot_id
    ON audit.snapshot_recovery_logs (snapshot_id);

COMMIT;
