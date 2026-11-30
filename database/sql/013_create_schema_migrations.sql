
BEGIN;

-- ============================================================
-- Database migration tracking
-- ============================================================

CREATE TABLE audit.schema_migrations (
    migration_version INTEGER PRIMARY KEY,

    migration_name VARCHAR(255) NOT NULL,

    checksum_sha256 VARCHAR(64) NOT NULL,

    applied_at TIMESTAMPTZ,

    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),

    execution_duration_ms BIGINT,

    -- --------------------------------------------------------
    -- Validation constraints
    -- --------------------------------------------------------

    CONSTRAINT uq_schema_migration_name
        UNIQUE (migration_name),

    CONSTRAINT chk_schema_migration_version
        CHECK (migration_version >= 1),

    CONSTRAINT chk_schema_migration_name
        CHECK (BTRIM(migration_name) <> ''),

    CONSTRAINT chk_schema_migration_checksum
        CHECK (checksum_sha256 ~ '^[0-9a-fA-F]{64}$'),

    CONSTRAINT chk_schema_migration_duration
        CHECK (
            execution_duration_ms IS NULL
            OR execution_duration_ms >= 0
        )
);

COMMIT;
