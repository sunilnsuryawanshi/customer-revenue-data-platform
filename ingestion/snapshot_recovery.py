import logging
import uuid
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from config.config_loader import load_config_bundle
from config.database import engine as default_engine
from ingestion.snapshot_manager import PreparedSnapshot, SnapshotStorage


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RecoveryBatchResult:
    claimed: int
    succeeded: int
    failed: int
    skipped: int
    manual_intervention_required: int


@dataclass(frozen=True, slots=True)
class RecoveryClaim:
    recovery_id: uuid.UUID
    snapshot_id: uuid.UUID
    worker_id: str
    attempt_number: int
    lease_generation: int
    snapshot_metadata: dict


class SnapshotRecoveryService:
    """Recover interrupted snapshot registration safely and idempotently."""

    def __init__(
        self,
        storage: SnapshotStorage | None = None,
        database_engine: Engine = default_engine,
        max_attempts: int | None = None,
        lease_duration_seconds: int = 300,
        retry_delay_seconds: int = 30,
        batch_size: int = 10,
    ) -> None:
        bundle = load_config_bundle()

        if max_attempts is None:
            max_attempts = bundle.ingestion.data.recovery_max_attempts

        if max_attempts < 1:
            raise ValueError("max_attempts must be positive.")

        if lease_duration_seconds <= 0:
            raise ValueError("lease_duration_seconds must be positive.")

        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds cannot be negative.")

        if batch_size < 1:
            raise ValueError("batch_size must be positive.")

        self.storage = storage or SnapshotStorage.from_config()
        self.engine = database_engine
        self.max_attempts = max_attempts
        self.lease_duration_seconds = lease_duration_seconds
        self.retry_delay_seconds = retry_delay_seconds
        self.batch_size = batch_size

    @staticmethod
    def _validate_worker_id(worker_id: str) -> None:
        if not worker_id or not worker_id.strip():
            raise ValueError("Recovery worker ID cannot be empty.")

        if len(worker_id) > 100:
            raise ValueError("Recovery worker ID cannot exceed 100 characters.")

    def recover_pending_snapshots(
        self,
        worker_id: str,
    ) -> RecoveryBatchResult:
        """Claim and process a batch of recoverable snapshots."""

        self._validate_worker_id(worker_id)

        claims = self._claim_batch(worker_id)

        succeeded = 0
        failed = 0
        skipped = 0
        manual_required = 0

        for claim in claims:
            outcome = self._process_claim(claim)

            if outcome == "succeeded":
                succeeded += 1
            elif outcome == "failed":
                failed += 1
            elif outcome == "manual_intervention_required":
                manual_required += 1
            else:
                skipped += 1

        result = RecoveryBatchResult(
            claimed=len(claims),
            succeeded=succeeded,
            failed=failed,
            skipped=skipped,
            manual_intervention_required=manual_required,
        )

        log_method = (
            logger.warning
            if result.failed or result.manual_intervention_required
            else logger.info
        )

        log_method(
            "Snapshot recovery batch completed | worker_id=%s | "
            "claimed=%s | succeeded=%s | failed=%s | skipped=%s | "
            "manual_intervention_required=%s",
            worker_id,
            result.claimed,
            result.succeeded,
            result.failed,
            result.skipped,
            result.manual_intervention_required,
        )

        return result

    def _claim_batch(self, worker_id: str) -> list[RecoveryClaim]:
        """Claim eligible snapshots and create immutable attempt records."""

        claims = []

        with self.engine.begin() as connection:
            # Close abandoned recovery logs for snapshots that have exhausted
            # their attempts and are eligible for manual intervention.
            connection.execute(
                text("""
                    UPDATE audit.snapshot_recovery_logs AS recovery_log
                    SET
                        status = 'skipped',
                        completed_at = clock_timestamp(),
                        error_message =
                            'Recovery lease expired after maximum recovery attempts were exhausted.'
                    FROM audit.ingestion_snapshots AS snapshot
                    WHERE recovery_log.snapshot_id = snapshot.snapshot_id
                      AND snapshot.status = 'registration_pending'
                      AND snapshot.recovery_attempts >= :max_attempts
                      AND (
                          snapshot.recovery_lease_expires_at IS NULL
                          OR snapshot.recovery_lease_expires_at <= clock_timestamp()
                      )
                      AND (
                          snapshot.next_recovery_at IS NULL
                          OR snapshot.next_recovery_at <= clock_timestamp()
                      )
                      AND recovery_log.recovery_worker_id =
                          snapshot.recovery_worker_id
                      AND recovery_log.recovery_lease_generation =
                          snapshot.recovery_lease_generation
                      AND recovery_log.status = 'running'
                """),
                {"max_attempts": self.max_attempts},
            )

            # Move exhausted snapshots to manual intervention.
            connection.execute(
                text("""
                    UPDATE audit.ingestion_snapshots
                    SET
                        status = 'manual_intervention_required',
                        recovery_worker_id = NULL,
                        recovery_lease_expires_at = NULL,
                        next_recovery_at = NULL
                    WHERE status = 'registration_pending'
                      AND recovery_attempts >= :max_attempts
                      AND (
                          recovery_lease_expires_at IS NULL
                          OR recovery_lease_expires_at <= clock_timestamp()
                      )
                      AND (
                          next_recovery_at IS NULL
                          OR next_recovery_at <= clock_timestamp()
                      )
                """),
                {"max_attempts": self.max_attempts},
            )

            rows = (
                connection.execute(
                    text("""
                        SELECT
                            snapshot_id,
                            source_name,
                            source_file_name,
                            file_format,
                            staging_path,
                            storage_path,
                            file_checksum,
                            size_bytes,
                            recovery_attempts,
                            recovery_lease_generation,
                            recovery_worker_id
                        FROM audit.ingestion_snapshots
                        WHERE status = 'registration_pending'
                          AND recovery_attempts < :max_attempts
                          AND (
                              recovery_lease_expires_at IS NULL
                              OR recovery_lease_expires_at <= clock_timestamp()
                          )
                          AND (
                              next_recovery_at IS NULL
                              OR next_recovery_at <= clock_timestamp()
                          )
                        ORDER BY created_at, snapshot_id
                        LIMIT :batch_size
                        FOR UPDATE SKIP LOCKED
                    """),
                    {
                        "max_attempts": self.max_attempts,
                        "batch_size": self.batch_size,
                    },
                )
                .mappings()
                .all()
            )

            for row in rows:
                snapshot_id = row["snapshot_id"]
                attempt_number = row["recovery_attempts"] + 1
                generation = row["recovery_lease_generation"] + 1

                # Close only the abandoned log belonging to the previous
                # recovery worker and fencing generation.
                connection.execute(
                    text("""
                        UPDATE audit.snapshot_recovery_logs
                        SET
                            status = 'skipped',
                            completed_at = clock_timestamp(),
                            error_message =
                                'Previous recovery lease expired; attempt superseded.'
                        WHERE snapshot_id = :snapshot_id
                          AND recovery_worker_id = :previous_worker_id
                          AND recovery_lease_generation = :previous_generation
                          AND status = 'running'
                    """),
                    {
                        "snapshot_id": snapshot_id,
                        "previous_worker_id": row["recovery_worker_id"],
                        "previous_generation": row["recovery_lease_generation"],
                    },
                )

                updated = connection.execute(
                    text("""
                        UPDATE audit.ingestion_snapshots
                        SET
                            recovery_attempts = :attempt_number,
                            recovery_worker_id = :worker_id,
                            recovery_lease_generation = :generation,
                            recovery_lease_expires_at =
                                clock_timestamp()
                                + make_interval(secs => :lease_seconds),
                            last_recovery_at = clock_timestamp(),
                            next_recovery_at = NULL
                        WHERE snapshot_id = :snapshot_id
                          AND status = 'registration_pending'
                        RETURNING snapshot_id
                    """),
                    {
                        "attempt_number": attempt_number,
                        "worker_id": worker_id,
                        "generation": generation,
                        "lease_seconds": self.lease_duration_seconds,
                        "snapshot_id": snapshot_id,
                    },
                ).scalar_one_or_none()

                if updated is None:
                    continue

                recovery_id = uuid.uuid4()

                connection.execute(
                    text("""
                        INSERT INTO audit.snapshot_recovery_logs (
                            recovery_id,
                            snapshot_id,
                            recovery_worker_id,
                            attempt_number,
                            recovery_lease_generation,
                            status
                        )
                        VALUES (
                            :recovery_id,
                            :snapshot_id,
                            :worker_id,
                            :attempt_number,
                            :generation,
                            'running'
                        )
                    """),
                    {
                        "recovery_id": recovery_id,
                        "snapshot_id": snapshot_id,
                        "worker_id": worker_id,
                        "attempt_number": attempt_number,
                        "generation": generation,
                    },
                )

                claims.append(
                    RecoveryClaim(
                        recovery_id=recovery_id,
                        snapshot_id=snapshot_id,
                        worker_id=worker_id,
                        attempt_number=attempt_number,
                        lease_generation=generation,
                        snapshot_metadata=dict(row),
                    )
                )

        return claims

    @staticmethod
    def _validate_manifest_metadata(
        snapshot: PreparedSnapshot,
        metadata: dict,
    ) -> None:
        """Ensure the manifest agrees with the registered database record."""

        expected = {
            "snapshot_id": metadata["snapshot_id"],
            "source_name": metadata["source_name"],
            "source_file_name": metadata["source_file_name"],
            "file_format": metadata["file_format"],
            "staging_path": Path(metadata["staging_path"]),
            "storage_path": Path(metadata["storage_path"]),
            "file_checksum": metadata["file_checksum"],
            "size_bytes": metadata["size_bytes"],
        }

        actual = {
            "snapshot_id": snapshot.snapshot_id,
            "source_name": snapshot.source_name,
            "source_file_name": snapshot.source_file_name,
            "file_format": snapshot.file_format,
            "staging_path": snapshot.staging_path,
            "storage_path": snapshot.storage_path,
            "file_checksum": snapshot.file_checksum,
            "size_bytes": snapshot.size_bytes,
        }

        if actual != expected:
            raise ValueError(
                "Snapshot manifest does not match registered database metadata."
            )

    def _process_claim(self, claim: RecoveryClaim) -> str:
        """Reconcile one claimed snapshot outside database transactions."""

        try:
            snapshot = self.storage.load_manifest(claim.snapshot_id)

            self._validate_manifest_metadata(
                snapshot,
                claim.snapshot_metadata,
            )

            # Filesystem work is deliberately outside the DB transaction.
            self.storage.reconcile(snapshot)

        except (OSError, ValueError, KeyError, TypeError) as exc:
            recorded = self._record_failure(claim, exc)

            if not recorded:
                return "skipped"

            if claim.attempt_number >= self.max_attempts:
                return "manual_intervention_required"

            return "failed"

        # Database completion is deliberately outside the filesystem
        # exception handler. A DB failure must not be classified as
        # a filesystem failure.
        self._complete_recovery(claim, snapshot)

        return "succeeded"

    def _complete_recovery(
        self,
        claim: RecoveryClaim,
        snapshot: PreparedSnapshot,
    ) -> None:
        """Publish a recovered snapshot only while its lease is valid."""

        with self.engine.begin() as connection:
            current = (
                connection.execute(
                    text("""
                        SELECT
                            status,
                            recovery_worker_id,
                            recovery_lease_generation,
                            recovery_lease_expires_at > clock_timestamp()
                                AS lease_valid
                        FROM audit.ingestion_snapshots
                        WHERE snapshot_id = :snapshot_id
                        FOR UPDATE
                    """),
                    {"snapshot_id": claim.snapshot_id},
                )
                .mappings()
                .one_or_none()
            )

            if (
                current is None
                or current["status"] != "registration_pending"
                or current["recovery_worker_id"] != claim.worker_id
                or current["recovery_lease_generation"] != claim.lease_generation
                or not current["lease_valid"]
            ):
                raise RuntimeError("Recovery worker no longer owns the snapshot lease.")

            updated = connection.execute(
                text("""
                    UPDATE audit.ingestion_snapshots
                    SET
                        status = 'available',
                        staging_path = NULL,
                        recovery_worker_id = NULL,
                        recovery_lease_expires_at = NULL,
                        last_recovery_error = NULL,
                        next_recovery_at = NULL
                    WHERE snapshot_id = :snapshot_id
                      AND status = 'registration_pending'
                """),
                {"snapshot_id": claim.snapshot_id},
            )

            if updated.rowcount != 1:
                raise RuntimeError("Snapshot could not transition to available.")

            logged = connection.execute(
                text("""
                    UPDATE audit.snapshot_recovery_logs
                    SET
                        status = 'succeeded',
                        completed_at = clock_timestamp(),
                        error_message = NULL
                    WHERE recovery_id = :recovery_id
                      AND snapshot_id = :snapshot_id
                      AND recovery_worker_id = :worker_id
                      AND recovery_lease_generation = :generation
                      AND status = 'running'
                """),
                {
                    "recovery_id": claim.recovery_id,
                    "snapshot_id": claim.snapshot_id,
                    "worker_id": claim.worker_id,
                    "generation": claim.lease_generation,
                },
            )

            if logged.rowcount != 1:
                raise RuntimeError("Recovery attempt log could not be completed.")

        # The database now confirms availability; manifest cleanup is safe.
        try:
            snapshot.manifest_path.unlink(missing_ok=True)
            self.storage._fsync_directory(self.storage.staging_directory)
        except OSError:
            # Database availability is already committed.
            # An orphan manifest can be cleaned up separately.
            pass

    def _record_failure(
        self,
        claim: RecoveryClaim,
        error: Exception,
    ) -> bool:
        """Record a failed attempt only if this worker still owns its lease."""

        message = f"{type(error).__name__}: {error}"[:4000]

        with self.engine.begin() as connection:
            current = (
                connection.execute(
                    text("""
                        SELECT
                            status,
                            recovery_worker_id,
                            recovery_lease_generation,
                            recovery_lease_expires_at > clock_timestamp()
                                AS lease_valid
                        FROM audit.ingestion_snapshots
                        WHERE snapshot_id = :snapshot_id
                        FOR UPDATE
                    """),
                    {"snapshot_id": claim.snapshot_id},
                )
                .mappings()
                .one_or_none()
            )

            if (
                current is None
                or current["status"] != "registration_pending"
                or current["recovery_worker_id"] != claim.worker_id
                or current["recovery_lease_generation"] != claim.lease_generation
                or not current["lease_valid"]
            ):
                return False

            exhausted = claim.attempt_number >= self.max_attempts

            connection.execute(
                text("""
                    UPDATE audit.ingestion_snapshots
                    SET
                        status = CASE
                            WHEN :exhausted
                            THEN 'manual_intervention_required'
                            ELSE 'registration_pending'
                        END,
                        recovery_worker_id = NULL,
                        recovery_lease_expires_at = NULL,
                        last_recovery_error = :error_message,
                        next_recovery_at = CASE
                            WHEN :exhausted THEN NULL
                            ELSE clock_timestamp()
                                + make_interval(secs => :retry_delay)
                        END
                    WHERE snapshot_id = :snapshot_id
                """),
                {
                    "exhausted": exhausted,
                    "error_message": message,
                    "retry_delay": self.retry_delay_seconds,
                    "snapshot_id": claim.snapshot_id,
                },
            )

            logged = connection.execute(
                text("""
                    UPDATE audit.snapshot_recovery_logs
                    SET
                        status = 'failed',
                        completed_at = clock_timestamp(),
                        error_message = :error_message
                    WHERE recovery_id = :recovery_id
                      AND status = 'running'
                      AND recovery_lease_generation = :generation
                """),
                {
                    "recovery_id": claim.recovery_id,
                    "generation": claim.lease_generation,
                    "error_message": message,
                },
            )

            if logged.rowcount != 1:
                raise RuntimeError("Failed recovery log could not be completed.")

        return True
