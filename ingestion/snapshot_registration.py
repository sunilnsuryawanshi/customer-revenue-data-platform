import uuid
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from config.config_loader import load_config_bundle
from config.database import engine as default_engine
from ingestion.snapshot_manager import (
    PreparedSnapshot,
    SnapshotStorage,
)


@dataclass(frozen=True, slots=True)
class RegistrationResult:
    ingestion_id: uuid.UUID
    status: str
    snapshot_id: uuid.UUID | None = None
    storage_path: Path | None = None
    skip_reason: str | None = None


class SnapshotRegistrationService:
    """Coordinate ingestion registration and immutable snapshot storage."""

    def __init__(
        self,
        storage: SnapshotStorage | None = None,
        database_engine: Engine = default_engine,
        lease_duration_seconds: int = 300,
    ) -> None:
        if lease_duration_seconds <= 0:
            raise ValueError("Lease duration must be positive.")

        self.storage = storage or SnapshotStorage.from_config()
        self.engine = database_engine
        self.lease_duration_seconds = lease_duration_seconds

    @staticmethod
    def _validate_worker_id(worker_id: str) -> None:
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id cannot be empty.")

        if len(worker_id) > 100:
            raise ValueError("worker_id cannot exceed 100 characters.")

    def register(
        self,
        source_path: Path,
        worker_id: str,
    ) -> RegistrationResult:
        """Register an ingestion attempt and make its snapshot available."""

        self._validate_worker_id(worker_id)

        bundle = load_config_bundle()
        source_config = bundle.source.data

        source = Path(source_path).expanduser()

        ingestion_id = uuid.uuid4()

        # Prepare and verify the immutable copy before database registration.
        snapshot = self.storage.prepare(
            source_path=source,
            source_name=source_config.name,
            ingestion_id=ingestion_id,
        )

        registration_status = self._register_database_records(
            snapshot=snapshot,
            worker_id=worker_id,
            bundle=bundle,
        )

        if registration_status == "skipped":
            self.storage.discard_prepared(snapshot)

            return RegistrationResult(
                ingestion_id=ingestion_id,
                status="skipped",
                skip_reason=(
                    "An active or successful ingestion already exists "
                    "for this source and checksum."
                ),
            )

        # Filesystem finalization occurs outside the database transaction.
        # If this fails, registration_pending remains recoverable.
        self.storage.finalize(snapshot)

        self._mark_snapshot_available(
            snapshot=snapshot,
            worker_id=worker_id,
        )

        # The manifest is no longer needed after availability is committed.
        snapshot.manifest_path.unlink(missing_ok=True)
        self.storage._fsync_directory(self.storage.staging_directory)

        return RegistrationResult(
            ingestion_id=ingestion_id,
            status="available",
            snapshot_id=snapshot.snapshot_id,
            storage_path=snapshot.storage_path,
        )

    def _register_database_records(
        self,
        snapshot: PreparedSnapshot,
        worker_id: str,
        bundle,
    ) -> str:
        source_config = bundle.source.data

        with self.engine.begin() as connection:
            # Create the ingestion attempt. The partial unique index protects
            # against concurrent active or successful duplicate ingestion.
            result = connection.execute(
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
                        :source_file_name,
                        :file_checksum,
                        'running',
                        clock_timestamp(),
                        :worker_id,
                        :config_version,
                        :config_checksum,
                        :source_config_ref,
                        :schema_name,
                        :schema_version
                    )
                    ON CONFLICT (source_name, file_checksum)
                    WHERE
                        status IN ('running', 'succeeded')
                        AND file_checksum IS NOT NULL
                    DO NOTHING
                    RETURNING ingestion_id
                """),
                {
                    "ingestion_id": snapshot.ingestion_id,
                    "source_name": snapshot.source_name,
                    "source_file_name": snapshot.source_file_name,
                    "file_checksum": snapshot.file_checksum,
                    "worker_id": worker_id,
                    "config_version": bundle.config_version,
                    "config_checksum": bundle.config_checksum,
                    "source_config_ref": bundle.source_config_ref,
                    "schema_name": source_config.schema_name,
                    "schema_version": str(source_config.schema_version),
                },
            )

            inserted_ingestion_id = result.scalar_one_or_none()

            if inserted_ingestion_id is None:
                # Keep the duplicate attempt in the permanent audit history.
                connection.execute(
                    text("""
                        INSERT INTO audit.ingestion_runs (
                            ingestion_id,
                            source_name,
                            source_file_name,
                            file_checksum,
                            status,
                            completed_at,
                            last_activity_at,
                            skip_reason
                        )
                        VALUES (
                            :ingestion_id,
                            :source_name,
                            :source_file_name,
                            :file_checksum,
                            'skipped',
                            clock_timestamp(),
                            clock_timestamp(),
                            :skip_reason
                        )
                    """),
                    {
                        "ingestion_id": snapshot.ingestion_id,
                        "source_name": snapshot.source_name,
                        "source_file_name": snapshot.source_file_name,
                        "file_checksum": snapshot.file_checksum,
                        "skip_reason": (
                            "An active or successful ingestion already "
                            "exists for this source and checksum."
                        ),
                    },
                )

                return "skipped"

            # Acquire the initial worker lease in the same transaction.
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
                        clock_timestamp()
                            + make_interval(secs => :lease_seconds),
                        'active'
                    )
                """),
                {
                    "ingestion_id": snapshot.ingestion_id,
                    "worker_id": worker_id,
                    "lease_seconds": self.lease_duration_seconds,
                },
            )

            # Register immutable snapshot metadata.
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
                        :source_file_name,
                        :file_format,
                        :staging_path,
                        :storage_path,
                        :file_checksum,
                        :size_bytes,
                        'registration_pending'
                    )
                """),
                {
                    "snapshot_id": snapshot.snapshot_id,
                    "source_name": snapshot.source_name,
                    "source_file_name": snapshot.source_file_name,
                    "file_format": snapshot.file_format,
                    "staging_path": str(snapshot.staging_path),
                    "storage_path": str(snapshot.storage_path),
                    "file_checksum": snapshot.file_checksum,
                    "size_bytes": snapshot.size_bytes,
                },
            )

            # One ingestion attempt references exactly one snapshot.
            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_snapshot_usage (
                        ingestion_id,
                        snapshot_id
                    )
                    VALUES (
                        :ingestion_id,
                        :snapshot_id
                    )
                """),
                {
                    "ingestion_id": snapshot.ingestion_id,
                    "snapshot_id": snapshot.snapshot_id,
                },
            )

        return "registered"

    def _mark_snapshot_available(
        self,
        snapshot: PreparedSnapshot,
        worker_id: str,
    ) -> None:
        """Publish the snapshot only while its original worker owns the lease."""

        with self.engine.begin() as connection:
            lease = connection.execute(
                text("""
                    SELECT
                        l.worker_id,
                        l.lease_generation,
                        l.status AS lease_status,
                        l.lease_expires_at > clock_timestamp()
                            AS lease_valid,
                        r.status AS ingestion_status
                    FROM audit.ingestion_leases AS l
                    JOIN audit.ingestion_runs AS r
                      ON r.ingestion_id = l.ingestion_id
                    WHERE l.ingestion_id = :ingestion_id
                    FOR UPDATE OF l, r
                """),
                {"ingestion_id": snapshot.ingestion_id},
            ).first()

            if lease is None:
                raise RuntimeError("Ingestion worker lease was not found.")

            if (
                lease.worker_id != worker_id
                or lease.lease_generation != 1
                or lease.lease_status != "active"
                or not lease.lease_valid
                or lease.ingestion_status != "running"
            ):
                raise RuntimeError(
                    "Worker no longer owns a valid ingestion lease. "
                    "Snapshot remains registration_pending."
                )

            result = connection.execute(
                text("""
                    UPDATE audit.ingestion_snapshots
                    SET
                        status = 'available',
                        staging_path = NULL
                    WHERE snapshot_id = :snapshot_id
                      AND status = 'registration_pending'
                """),
                {"snapshot_id": snapshot.snapshot_id},
            )

            if result.rowcount != 1:
                raise RuntimeError("Snapshot could not transition to available.")
