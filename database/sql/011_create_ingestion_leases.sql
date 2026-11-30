
BEGIN;

-- ============================================================
-- Ingestion worker lease management
-- ============================================================

CREATE TABLE audit.ingestion_leases (
    ingestion_id UUID PRIMARY KEY,

    worker_id VARCHAR(100) NOT NULL,

    lease_generation BIGINT NOT NULL DEFAULT 1,

    acquired_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    last_activity_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    lease_expires_at TIMESTAMPTZ NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'active',

    -- --------------------------------------------------------
    -- Relationships
    -- --------------------------------------------------------

    CONSTRAINT fk_ingestion_lease_run
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id)
        ON DELETE RESTRICT,

    -- --------------------------------------------------------
    -- Constraints
    -- --------------------------------------------------------

    CONSTRAINT chk_ingestion_lease_worker
        CHECK (BTRIM(worker_id) <> ''),

    CONSTRAINT chk_ingestion_lease_generation
        CHECK (lease_generation >= 1),

    CONSTRAINT chk_ingestion_lease_status
        CHECK (
            status IN (
                'active',
                'revoked'
            )
        ),

    CONSTRAINT chk_ingestion_lease_timestamps
        CHECK (
            last_activity_at >= acquired_at
            AND lease_expires_at > acquired_at
        )
);

-- Efficiently locate expired active leases.
CREATE INDEX idx_ingestion_leases_expiration
    ON audit.ingestion_leases (lease_expires_at)
    WHERE status = 'active';

-- Efficiently locate leases by worker.
CREATE INDEX idx_ingestion_leases_worker
    ON audit.ingestion_leases (worker_id);

COMMIT;
