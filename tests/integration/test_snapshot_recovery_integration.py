import tempfile
import uuid
from pathlib import Path

from sqlalchemy import text

from config.config_loader import load_config_bundle
from config.database import engine
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_recovery import SnapshotRecoveryService

bundle = load_config_bundle()
ingestion_id = uuid.uuid4()
worker_id = f"recovery-setup-{uuid.uuid4().hex[:12]}"
recovery_worker = f"recovery-test-{uuid.uuid4().hex[:12]}"

with tempfile.TemporaryDirectory() as temporary_directory:
    root = Path(temporary_directory)

    source = root / "recovery_test.csv"
    source.write_text(
        f"customerID,tenure\nRECOVERY-{uuid.uuid4().hex},17\n",
        encoding="utf-8",
    )

    storage = SnapshotStorage(root / "snapshots")

    snapshot = storage.prepare(
        source_path=source,
        source_name=bundle.source.data.name,
        ingestion_id=ingestion_id,
    )

    try:
        # Simulate a committed registration_pending snapshot.
        with engine.begin() as connection:
            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_runs (
                        ingestion_id,
                        source_name,
                        source_file_name,
                        file_checksum,
                        status,
                        last_activity_at,
                        worker_id,
                        config_version,
                        config_checksum,
                        source_config_ref,
                        schema_name,
                        schema_version
                    )
                    VALUES (
                        :ingestion_id,
                        :source_name,
                        :file_name,
                        :checksum,
                        'running',
                        clock_timestamp(),
                        :worker_id,
                        :config_version,
                        :config_checksum,
                        :source_config_ref,
                        :schema_name,
                        :schema_version
                    )
                """),
                {
                    "ingestion_id": ingestion_id,
                    "source_name": snapshot.source_name,
                    "file_name": snapshot.source_file_name,
                    "checksum": snapshot.file_checksum,
                    "worker_id": worker_id,
                    "config_version": bundle.config_version,
                    "config_checksum": bundle.config_checksum,
                    "source_config_ref": bundle.source_config_ref,
                    "schema_name": bundle.source.data.schema_name,
                    "schema_version": str(bundle.source.data.schema_version),
                },
            )

            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_leases (
                        ingestion_id,
                        worker_id,
                        lease_generation,
                        last_activity_at,
                        lease_expires_at,
                        status
                    )
                    VALUES (
                        :ingestion_id,
                        :worker_id,
                        1,
                        clock_timestamp(),
                        clock_timestamp() + INTERVAL '10 minutes',
                        'active'
                    )
                """),
                {
                    "ingestion_id": ingestion_id,
                    "worker_id": worker_id,
                },
            )

            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_snapshots (
                        snapshot_id,
                        source_name,
                        source_file_name,
                        file_format,
                        staging_path,
                        storage_path,
                        file_checksum,
                        size_bytes,
                        status
                    )
                    VALUES (
                        :snapshot_id,
                        :source_name,
                        :file_name,
                        :file_format,
                        :staging_path,
                        :storage_path,
                        :checksum,
                        :size_bytes,
                        'registration_pending'
                    )
                """),
                {
                    "snapshot_id": snapshot.snapshot_id,
                    "source_name": snapshot.source_name,
                    "file_name": snapshot.source_file_name,
                    "file_format": snapshot.file_format,
                    "staging_path": str(snapshot.staging_path),
                    "storage_path": str(snapshot.storage_path),
                    "checksum": snapshot.file_checksum,
                    "size_bytes": snapshot.size_bytes,
                },
            )

            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_snapshot_usage (
                        ingestion_id,
                        snapshot_id
                    )
                    VALUES (:ingestion_id, :snapshot_id)
                """),
                {
                    "ingestion_id": ingestion_id,
                    "snapshot_id": snapshot.snapshot_id,
                },
            )

        print("Created registration_pending snapshot.")
        print("Staging file exists:", snapshot.staging_path.is_file())
        print("Permanent file exists:", snapshot.storage_path.exists())

        # Run the actual recovery service.
        recovery = SnapshotRecoveryService(
            storage=storage,
            database_engine=engine,
            max_attempts=5,
        )

        result = recovery.recover_pending_snapshots(
            worker_id=recovery_worker,
        )

        print("\n===== RECOVERY RESULT =====")
        print(result)

        assert result.claimed == 1
        assert result.succeeded == 1
        assert result.failed == 0
        assert result.skipped == 0
        assert result.manual_intervention_required == 0

        with engine.connect() as connection:
            row = (
                connection.execute(
                    text("""
                    SELECT
                        s.status,
                        s.staging_path,
                        s.storage_path,
                        s.recovery_attempts,
                        s.recovery_lease_generation,
                        s.recovery_worker_id,
                        s.recovery_lease_expires_at,
                        l.status AS recovery_log_status,
                        l.attempt_number,
                        l.completed_at
                    FROM audit.ingestion_snapshots AS s
                    JOIN audit.snapshot_recovery_logs AS l
                      ON l.snapshot_id = s.snapshot_id
                    WHERE s.snapshot_id = :snapshot_id
                """),
                    {"snapshot_id": snapshot.snapshot_id},
                )
                .mappings()
                .one()
            )

        print("\n===== DATABASE VERIFICATION =====")
        for key, value in row.items():
            print(f"{key}: {value}")

        assert row["status"] == "available"
        assert row["staging_path"] is None
        assert row["recovery_attempts"] == 1
        assert row["recovery_lease_generation"] == 1
        assert row["recovery_worker_id"] is None
        assert row["recovery_lease_expires_at"] is None
        assert row["recovery_log_status"] == "succeeded"
        assert row["attempt_number"] == 1
        assert row["completed_at"] is not None
        assert snapshot.storage_path.is_file()
        assert not snapshot.staging_path.exists()

        print("\nSUCCESS: PostgreSQL snapshot recovery verified.")

    finally:
        # Delete only records created by this test.
        with engine.begin() as connection:
            connection.execute(
                text("""
                    DELETE FROM audit.snapshot_recovery_logs
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot.snapshot_id},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshot_usage
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_leases
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshots
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot.snapshot_id},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )

        print("Temporary integration records cleaned up.")
