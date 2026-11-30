
BEGIN;

-- ============================================================
-- 1. Source snapshot metadata and lifecycle management
-- ============================================================

CREATE TABLE audit.ingestion_snapshots (
    snapshot_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    source_name VARCHAR(100) NOT NULL,
    source_file_name VARCHAR(255) NOT NULL,
    file_format VARCHAR(10) NOT NULL,

    staging_path TEXT,
    storage_path TEXT NOT NULL,

    file_checksum VARCHAR(64) NOT NULL,
    size_bytes BIGINT NOT NULL,

    status VARCHAR(40) NOT NULL DEFAULT 'registration_pending',

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    retention_until TIMESTAMPTZ,
    manual_hold BOOLEAN NOT NULL DEFAULT FALSE,

    -- Snapshot recovery metadata
    recovery_attempts INTEGER NOT NULL DEFAULT 0,
    last_recovery_at TIMESTAMPTZ,
    next_recovery_at TIMESTAMPTZ,
    last_recovery_error TEXT,

    -- Recovery worker lease and fencing metadata
    recovery_worker_id VARCHAR(100),
    recovery_lease_expires_at TIMESTAMPTZ,
    recovery_lease_generation BIGINT NOT NULL DEFAULT 0,

    CONSTRAINT chk_snapshot_file_format
        CHECK (file_format IN ('csv', 'xlsx', 'json')),

    CONSTRAINT chk_snapshot_status
        CHECK (
            status IN (
                'temporary',
                'registration_pending',
                'available',
                'pending_deletion',
                'deleted',
                'deletion_failed',
                'manual_intervention_required'
            )
        ),

    CONSTRAINT chk_snapshot_checksum
        CHECK (file_checksum ~ '^[0-9a-fA-F]{64}$'),

    CONSTRAINT chk_snapshot_size
        CHECK (size_bytes >= 0),

    CONSTRAINT chk_snapshot_recovery_attempts
        CHECK (recovery_attempts >= 0),

    CONSTRAINT chk_snapshot_recovery_generation
        CHECK (recovery_lease_generation >= 0),

    CONSTRAINT chk_snapshot_storage_path
        CHECK (BTRIM(storage_path) <> ''),

    CONSTRAINT chk_snapshot_staging_path
        CHECK (
            staging_path IS NULL
            OR BTRIM(staging_path) <> ''
        ),

    CONSTRAINT chk_snapshot_recovery_lease
        CHECK (
            (
                recovery_worker_id IS NULL
                AND recovery_lease_expires_at IS NULL
            )
            OR
            (
                recovery_worker_id IS NOT NULL
                AND recovery_lease_expires_at IS NOT NULL
            )
        )
);

-- Permanent paths must never be reused.
CREATE UNIQUE INDEX uq_ingestion_snapshot_storage_path
    ON audit.ingestion_snapshots (storage_path);

-- Prevent staging-path collisions.
CREATE UNIQUE INDEX uq_ingestion_snapshot_staging_path
    ON audit.ingestion_snapshots (staging_path)
    WHERE staging_path IS NOT NULL;


-- ============================================================
-- 2. Snapshot usage: one snapshot can serve multiple attempts
-- ============================================================

CREATE TABLE audit.ingestion_snapshot_usage (
    ingestion_id UUID PRIMARY KEY,

    snapshot_id UUID NOT NULL,

    attached_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_snapshot_usage_ingestion
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_snapshot_usage_snapshot
        FOREIGN KEY (snapshot_id)
        REFERENCES audit.ingestion_snapshots (snapshot_id)
        ON DELETE RESTRICT
);

-- Efficiently find all attempts using a snapshot.
CREATE INDEX idx_snapshot_usage_snapshot_id
    ON audit.ingestion_snapshot_usage (snapshot_id);


COMMIT;
