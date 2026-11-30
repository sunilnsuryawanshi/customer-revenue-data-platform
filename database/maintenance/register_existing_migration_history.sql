BEGIN;

-- Safety check: prevent accidental duplicate registration.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM audit.schema_migrations
    ) THEN
        RAISE EXCEPTION
            'Migration history table is not empty. Registration aborted.';
    END IF;
END;
$$;

-- Register migrations that have already been executed.
-- Historical execution timestamps and durations are unknown,
-- so applied_at and execution_duration_ms remain NULL.

INSERT INTO audit.schema_migrations (
    migration_version,
    migration_name,
    checksum_sha256,
    applied_at,
    execution_duration_ms
)
VALUES
    (
        1,
        '001_create_schemas.sql',
        'baa361ab0a773d1ec30da968722e747a899a3c53f86acf34df5c032e08cfbead',
        NULL,
        NULL
    ),
    (
        2,
        '002_create_ingestion_audit.sql',
        '5eb725cc7e5654e0a9d24456d1560ee2de327eca66730fe43d3751e46a22ea94',
        NULL,
        NULL
    ),
    (
        3,
        '003_create_raw_customers.sql',
        'f9d44238109867615ff40b437952c03b9e3f4b889bb30a13258504a5f9c0e5cf',
        NULL,
        NULL
    ),
    (
        4,
        '004_create_quarantined_records.sql',
        'ebcff08e41a621f85fc4fed13b8f020fc330119b5328b6927a5986eee4a2bbbb',
        NULL,
        NULL
    ),
    (
        5,
        '005_update_ingestion_audit.sql',
        '094a90e4e47f643b4c7fa879a3511aaa6bdd8564c580147c995f2fe02fc89e75',
        NULL,
        NULL
    ),
    (
        6,
        '006_create_ingestion_deduplication_index.sql',
        'e9e25f75b0f76967ed67d39feccca89d0517b7c9f78c08697244b51931e88245',
        NULL,
        NULL
    ),
    (
        7,
        '007_extend_ingestion_audit_metadata.sql',
        '1ef8b7870d453e4b913e335ee64a65b679083df3746da9f39b742cfe7688dec3',
        NULL,
        NULL
    ),
    (
        8,
        '008_add_quarantine_source_location.sql',
        '651d832e6bdbE1d06a200b848157d2c24dcda82dfc01e928a1e5cd0458be5e1f',
        NULL,
        NULL
    ),
    (
        9,
        '009_create_ingestion_snapshots.sql',
        '1c3b10d486123c9694cc2efb2d9f87043b2233ae7534072e4eaf04e84827d3b2',
        NULL,
        NULL
    ),
    (
        10,
        '010_create_snapshot_recovery_logs.sql',
        '6cb0aa2ef351d4094d603a0b709fa99bc82f7e3a7fe25793bb89efb228e511d5',
        NULL,
        NULL
    ),
    (
        11,
        '011_create_ingestion_leases.sql',
        'afee2260a7b3a7ad20a51880c42c3293e8e35e6e9c95946ce1468a533d692177',
        NULL,
        NULL
    ),
    (
        12,
        '012_create_operational_alerts.sql',
        'f986bea53c30cba723db9fe39576ee9728d0471c332b7692c7bef249e7c3be93',
        NULL,
        NULL
    ),
    (
        13,
        '013_create_schema_migrations.sql',
        'aca262d253354db0ef4ff6dad627528144774e94aad6928c57bbbd13f0271eaa',
        NULL,
        NULL
    );

COMMIT;