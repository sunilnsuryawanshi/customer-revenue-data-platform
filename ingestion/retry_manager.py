import logging
import random
import re
from dataclasses import dataclass
from typing import Any, ClassVar
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import (
    DBAPIError,
    OperationalError,
    SQLAlchemyError,
)
from sqlalchemy.exc import (
    TimeoutError as SQLAlchemyTimeoutError,
)

from config.database import engine as default_engine


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class RetryDispatch:
    """A newly created retry attempt ready for worker execution."""

    ingestion_id: UUID
    retry_of_ingestion_id: UUID
    correlation_id: UUID
    snapshot_id: UUID
    attempt_number: int
    status: str
    worker_id: str | None
    lease_generation: int | None


class RetryManager:
    """Own failure classification, retry scheduling and retry creation."""

    TRANSIENT_SQLSTATES: ClassVar[set[str]] = {
        "40001",  # Serialization failure
        "40P01",  # Deadlock detected
        "55P03",  # Lock not available
        "53300",  # Too many connections
        "57P01",  # Admin shutdown
        "57P02",  # Crash shutdown
        "57P03",  # Cannot connect now
    }

    def __init__(
        self,
        database_engine: Engine = default_engine,
        lease_duration_seconds: int = 300,
        jitter_ratio: float = 0.2,
        permanent_exceptions: tuple[type[Exception], ...] = (),
    ) -> None:
        if lease_duration_seconds <= 0:
            raise ValueError("Lease duration must be positive.")

        if not 0 <= jitter_ratio < 1:
            raise ValueError("Jitter ratio must be between 0 and 1.")

        self.engine = database_engine
        self.lease_duration_seconds = lease_duration_seconds
        self.jitter_ratio = jitter_ratio
        self.permanent_exceptions = permanent_exceptions

    @staticmethod
    def _get_sqlstate(exc: Exception) -> str | None:
        if not isinstance(exc, DBAPIError):
            return None

        original_error = exc.orig

        return getattr(original_error, "sqlstate", None) or getattr(
            original_error, "pgcode", None
        )

    def _classify_failure(self, exc: Exception) -> tuple[str, bool]:
        """Return the error code and whether the failure is retryable."""

        if isinstance(exc, self.permanent_exceptions):
            return "permanent_processing_failure", False

        if isinstance(exc, (FileNotFoundError, ValueError, TypeError)):
            return "source_or_configuration_failure", False

        if isinstance(exc, (TimeoutError, ConnectionError, SQLAlchemyTimeoutError)):
            return "transient_database_or_connection_failure", True

        if isinstance(exc, DBAPIError):
            if exc.connection_invalidated:
                return "transient_database_connection_failure", True

            sqlstate = self._get_sqlstate(exc)

            if sqlstate and (
                sqlstate.startswith("08") or sqlstate in self.TRANSIENT_SQLSTATES
            ):
                return "transient_database_failure", True

            # Operational errors without SQLSTATE commonly indicate a
            # connection-level failure. Errors with a known, non-transient
            # SQLSTATE are deliberately not retried.
            if isinstance(exc, OperationalError) and sqlstate is None:
                return "transient_database_or_connection_failure", True

            return "database_failure", False

        if isinstance(exc, SQLAlchemyError):
            return "database_failure", False

        return "ingestion_processing_failure", False

    @staticmethod
    def _safe_error_message(exc: Exception) -> str:
        """Limit and redact common credential patterns in error messages."""

        message = f"{type(exc).__name__}: {exc!s}"

        message = re.sub(
            r"(?i)\b(password|passwd|pwd|token|secret|api[_-]?key)"
            r"(\s*[=:]\s*)([^\s,;]+)",
            r"\1\2[REDACTED]",
            message,
        )

        message = re.sub(
            r"(://[^:/@\s]+:)[^@\s]+@",
            r"\1[REDACTED]@",
            message,
        )

        return message[:2000]

    def _calculate_retry_delay(
        self,
        attempt_number: int,
        max_retries: int,
        backoff_seconds: list[int],
    ) -> float | None:
        """Calculate exponential backoff with bounded random jitter."""

        if attempt_number > max_retries or not backoff_seconds:
            return None

        base_delay = backoff_seconds[min(attempt_number - 1, len(backoff_seconds) - 1)]

        jitter_multiplier = random.uniform(
            1 - self.jitter_ratio,
            1 + self.jitter_ratio,
        )

        return max(0.0, base_delay * jitter_multiplier)

    def record_failure(
        self,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int,
        rows_read: int,
        exc: Exception,
        config_bundle: Any | None,
    ) -> bool:
        """
        Persist a failed attempt after its processing transaction rolls back.

        Only the current worker holding a valid lease can record the failure.
        """

        self._validate_worker_id(worker_id)

        if lease_generation < 1:
            raise ValueError("lease_generation must be positive.")

        if rows_read < 0:
            raise ValueError("rows_read cannot be negative.")

        error_code, retryable = self._classify_failure(exc)
        error_message = self._safe_error_message(exc)

        retry_delay = None

        with self.engine.begin() as connection:
            attempt = (
                connection.execute(
                    text("""
                        SELECT
                            l.worker_id,
                            l.lease_generation,
                            l.status AS lease_status,
                            l.lease_expires_at > clock_timestamp()
                                AS lease_valid,

                            r.status AS ingestion_status,
                            r.worker_id AS ingestion_worker_id,
                            r.attempt_number

                        FROM audit.ingestion_leases AS l

                        JOIN audit.ingestion_runs AS r
                          ON r.ingestion_id = l.ingestion_id

                        WHERE l.ingestion_id = :ingestion_id

                        FOR UPDATE OF l, r
                    """),
                    {"ingestion_id": ingestion_id},
                )
                .mappings()
                .one_or_none()
            )

            if attempt is None:
                return False

            if (
                attempt["worker_id"] != worker_id
                or attempt["ingestion_worker_id"] != worker_id
                or attempt["lease_generation"] != lease_generation
                or attempt["lease_status"] != "active"
                or not attempt["lease_valid"]
                or attempt["ingestion_status"] != "running"
            ):
                return False

            if retryable and config_bundle is not None:
                ingestion_config = config_bundle.ingestion.data

                retry_delay = self._calculate_retry_delay(
                    attempt_number=attempt["attempt_number"],
                    max_retries=ingestion_config.max_retries,
                    backoff_seconds=ingestion_config.retry_backoff_seconds,
                )

            update_result = connection.execute(
                text("""
                    UPDATE audit.ingestion_runs
                    SET
                        status = 'failed',
                        completed_at = clock_timestamp(),
                        last_activity_at = clock_timestamp(),
                        rows_read = :rows_read,
                        rows_inserted = 0,
                        rows_rejected = 0,
                        error_code = :error_code,
                        error_message = :error_message,
                        next_retry_at = CASE
                            WHEN CAST(:retry_delay AS DOUBLE PRECISION) IS NULL
                                THEN NULL
                            ELSE clock_timestamp()
                                + make_interval(
                                    secs => CAST(
                                        :retry_delay AS DOUBLE PRECISION
                                    )
                                )
                        END

                    WHERE ingestion_id = :ingestion_id
                      AND status = 'running'
                      AND worker_id = :worker_id
                """),
                {
                    "ingestion_id": ingestion_id,
                    "worker_id": worker_id,
                    "rows_read": rows_read,
                    "error_code": error_code,
                    "error_message": error_message,
                    "retry_delay": retry_delay,
                },
            )

            if update_result.rowcount != 1:
                raise RuntimeError(
                    "Could not persist failure for the current ingestion owner."
                )

            lease_result = connection.execute(
                text("""
                    UPDATE audit.ingestion_leases
                    SET status = 'revoked'
                    WHERE ingestion_id = :ingestion_id
                      AND worker_id = :worker_id
                      AND lease_generation = :lease_generation
                      AND status = 'active'
                """),
                {
                    "ingestion_id": ingestion_id,
                    "worker_id": worker_id,
                    "lease_generation": lease_generation,
                },
            )

            if lease_result.rowcount != 1:
                raise RuntimeError(
                    "Could not revoke the failed ingestion's worker lease."
                )

        logger.error(
            "Ingestion failure recorded | ingestion_id=%s | "
            "worker_id=%s | error_code=%s | retryable=%s | "
            "retry_delay_seconds=%s | rows_read=%s",
            ingestion_id,
            worker_id,
            error_code,
            retryable,
            retry_delay,
            rows_read,
        )

        return True

    @staticmethod
    def _validate_worker_id(worker_id: str) -> None:
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id cannot be empty.")

        if len(worker_id) > 100:
            raise ValueError("worker_id cannot exceed 100 characters.")

    def create_due_retries(
        self,
        worker_id: str,
        config_bundle: Any,
        batch_size: int = 10,
    ) -> list[RetryDispatch]:
        """
        Atomically create due retry attempts.

        Each new attempt:
        - Uses the same correlation ID.
        - References its immediate failed parent.
        - Increments the attempt number.
        - Reuses the original immutable snapshot.
        - Receives a new worker lease when dispatchable.
        """

        self._validate_worker_id(worker_id)

        if batch_size < 1:
            raise ValueError("batch_size must be positive.")

        if not config_bundle:
            raise ValueError("A validated configuration bundle is required.")

        max_retries = config_bundle.ingestion.data.max_retries
        dispatches: list[RetryDispatch] = []

        with self.engine.begin() as connection:
            # Remove schedules that are no longer eligible under the
            # currently configured retry limit.
            connection.execute(
                text("""
                    UPDATE audit.ingestion_runs
                    SET next_retry_at = NULL
                    WHERE status = 'failed'
                      AND next_retry_at IS NOT NULL
                      AND attempt_number > :max_retries
                """),
                {"max_retries": max_retries},
            )

            due_attempts = (
                connection.execute(
                    text("""
                        SELECT
                            r.ingestion_id AS parent_ingestion_id,
                            r.source_name,
                            r.source_file_name,
                            r.file_checksum,
                            r.correlation_id,
                            r.attempt_number,
                            r.config_version,
                            r.config_checksum,
                            r.source_config_ref,
                            r.schema_name,
                            r.schema_version,

                            u.snapshot_id,

                            s.status AS snapshot_status

                        FROM audit.ingestion_runs AS r

                        JOIN audit.ingestion_snapshot_usage AS u
                          ON u.ingestion_id = r.ingestion_id

                        JOIN audit.ingestion_snapshots AS s
                          ON s.snapshot_id = u.snapshot_id

                        WHERE r.status = 'failed'
                          AND r.next_retry_at <= clock_timestamp()
                          AND r.attempt_number <= :max_retries
                          AND s.status = 'available'

                          AND NOT EXISTS (
                              SELECT 1
                              FROM audit.ingestion_runs AS child
                              WHERE child.retry_of_ingestion_id =
                                    r.ingestion_id
                          )

                        ORDER BY
                            r.next_retry_at,
                            r.started_at

                        LIMIT :batch_size

                        FOR UPDATE OF r, s SKIP LOCKED
                    """),
                    {
                        "max_retries": max_retries,
                        "batch_size": batch_size,
                    },
                )
                .mappings()
                .all()
            )

            for parent in due_attempts:
                new_ingestion_id = uuid4()
                new_attempt_number = parent["attempt_number"] + 1

                # The partial unique index prevents retrying a source
                # already running or successfully ingested elsewhere.
                inserted_id = connection.execute(
                    text("""
                        INSERT INTO audit.ingestion_runs (
                            ingestion_id,
                            source_name,
                            source_file_name,
                            file_checksum,
                            status,
                            correlation_id,
                            retry_of_ingestion_id,
                            attempt_number,
                            worker_id,
                            last_activity_at,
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
                            :correlation_id,
                            :retry_of_ingestion_id,
                            :attempt_number,
                            :worker_id,
                            clock_timestamp(),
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
                        "ingestion_id": new_ingestion_id,
                        "source_name": parent["source_name"],
                        "source_file_name": parent["source_file_name"],
                        "file_checksum": parent["file_checksum"],
                        "correlation_id": parent["correlation_id"],
                        "retry_of_ingestion_id": parent["parent_ingestion_id"],
                        "attempt_number": new_attempt_number,
                        "worker_id": worker_id,
                        "config_version": parent["config_version"],
                        "config_checksum": parent["config_checksum"],
                        "source_config_ref": parent["source_config_ref"],
                        "schema_name": parent["schema_name"],
                        "schema_version": parent["schema_version"],
                    },
                ).scalar_one_or_none()

                if inserted_id is None:
                    # Preserve the retry attempt in audit history without
                    # dispatching it if another ingestion already owns
                    # this source and checksum.
                    connection.execute(
                        text("""
                            INSERT INTO audit.ingestion_runs (
                                ingestion_id,
                                source_name,
                                source_file_name,
                                file_checksum,
                                status,
                                completed_at,
                                correlation_id,
                                retry_of_ingestion_id,
                                attempt_number,
                                last_activity_at,
                                config_version,
                                config_checksum,
                                source_config_ref,
                                schema_name,
                                schema_version,
                                skip_reason
                            )
                            VALUES (
                                :ingestion_id,
                                :source_name,
                                :source_file_name,
                                :file_checksum,
                                'skipped',
                                clock_timestamp(),
                                :correlation_id,
                                :retry_of_ingestion_id,
                                :attempt_number,
                                clock_timestamp(),
                                :config_version,
                                :config_checksum,
                                :source_config_ref,
                                :schema_name,
                                :schema_version,
                                :skip_reason
                            )
                        """),
                        {
                            "ingestion_id": new_ingestion_id,
                            "source_name": parent["source_name"],
                            "source_file_name": parent["source_file_name"],
                            "file_checksum": parent["file_checksum"],
                            "correlation_id": parent["correlation_id"],
                            "retry_of_ingestion_id": parent["parent_ingestion_id"],
                            "attempt_number": new_attempt_number,
                            "config_version": parent["config_version"],
                            "config_checksum": parent["config_checksum"],
                            "source_config_ref": parent["source_config_ref"],
                            "schema_name": parent["schema_name"],
                            "schema_version": parent["schema_version"],
                            "skip_reason": (
                                "A running or successful ingestion already "
                                "exists for this source and checksum."
                            ),
                        },
                    )

                    status = "skipped"
                    dispatch_worker_id = None
                    lease_generation = None

                else:
                    lease_generation = 1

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
                                :lease_generation,
                                clock_timestamp(),
                                clock_timestamp()
                                    + make_interval(secs => :lease_seconds),
                                'active'
                            )
                        """),
                        {
                            "ingestion_id": new_ingestion_id,
                            "worker_id": worker_id,
                            "lease_generation": lease_generation,
                            "lease_seconds": self.lease_duration_seconds,
                        },
                    )

                    status = "running"
                    dispatch_worker_id = worker_id

                # Both running and skipped attempts retain their snapshot
                # relationship and audit history.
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
                        "ingestion_id": new_ingestion_id,
                        "snapshot_id": parent["snapshot_id"],
                    },
                )

                # The new attempt now represents this retry.
                connection.execute(
                    text("""
                        UPDATE audit.ingestion_runs
                        SET next_retry_at = NULL
                        WHERE ingestion_id = :parent_ingestion_id
                          AND status = 'failed'
                    """),
                    {"parent_ingestion_id": parent["parent_ingestion_id"]},
                )

                dispatches.append(
                    RetryDispatch(
                        ingestion_id=new_ingestion_id,
                        retry_of_ingestion_id=parent["parent_ingestion_id"],
                        correlation_id=parent["correlation_id"],
                        snapshot_id=parent["snapshot_id"],
                        attempt_number=new_attempt_number,
                        status=status,
                        worker_id=dispatch_worker_id,
                        lease_generation=lease_generation,
                    )
                )

        for dispatch in dispatches:
            if dispatch.status == "running":
                logger.info(
                    "Retry attempt created | ingestion_id=%s | "
                    "retry_of_ingestion_id=%s | attempt_number=%s | "
                    "correlation_id=%s | worker_id=%s",
                    dispatch.ingestion_id,
                    dispatch.retry_of_ingestion_id,
                    dispatch.attempt_number,
                    dispatch.correlation_id,
                    dispatch.worker_id,
                )
            else:
                logger.warning(
                    "Retry attempt skipped | ingestion_id=%s | "
                    "retry_of_ingestion_id=%s | attempt_number=%s | "
                    "correlation_id=%s",
                    dispatch.ingestion_id,
                    dispatch.retry_of_ingestion_id,
                    dispatch.attempt_number,
                    dispatch.correlation_id,
                )

        return dispatches
