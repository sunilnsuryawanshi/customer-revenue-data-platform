import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError, SQLAlchemyError

from config.config_loader import BASE_DIR, load_config_bundle
from config.database import engine as default_engine
from config.schema_loader import load_schema
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.source_reader import calculate_checksum, iter_source_batches
from validation.models import ValidationIssue
from validation.validator import validate_dataframe

RAW_COLUMNS = (
    "customerID",
    "gender",
    "SeniorCitizen",
    "Partner",
    "Dependents",
    "tenure",
    "PhoneService",
    "MultipleLines",
    "InternetService",
    "OnlineSecurity",
    "OnlineBackup",
    "DeviceProtection",
    "TechSupport",
    "StreamingTV",
    "StreamingMovies",
    "Contract",
    "PaperlessBilling",
    "PaymentMethod",
    "MonthlyCharges",
    "TotalCharges",
    "Churn",
)


RAW_INSERT_SQL = """
    INSERT INTO raw.customers (
        ingestion_id,
        "customerID",
        "gender",
        "SeniorCitizen",
        "Partner",
        "Dependents",
        "tenure",
        "PhoneService",
        "MultipleLines",
        "InternetService",
        "OnlineSecurity",
        "OnlineBackup",
        "DeviceProtection",
        "TechSupport",
        "StreamingTV",
        "StreamingMovies",
        "Contract",
        "PaperlessBilling",
        "PaymentMethod",
        "MonthlyCharges",
        "TotalCharges",
        "Churn"
    )
    VALUES (
        :ingestion_id,
        :customerID,
        :gender,
        :SeniorCitizen,
        :Partner,
        :Dependents,
        :tenure,
        :PhoneService,
        :MultipleLines,
        :InternetService,
        :OnlineSecurity,
        :OnlineBackup,
        :DeviceProtection,
        :TechSupport,
        :StreamingTV,
        :StreamingMovies,
        :Contract,
        :PaperlessBilling,
        :PaymentMethod,
        :MonthlyCharges,
        :TotalCharges,
        :Churn
    )
"""


QUARANTINE_INSERT_SQL = """
    INSERT INTO audit.quarantined_records (
        ingestion_id,
        source_row_number,
        schema_name,
        schema_version,
        raw_record,
        validation_issues,
        source_location
    )
    VALUES (
        :ingestion_id,
        :source_row_number,
        :schema_name,
        :schema_version,
        CAST(:raw_record AS JSONB),
        CAST(:validation_issues AS JSONB),
        CAST(:source_location AS JSONB)
    )
"""


class LeaseLostError(RuntimeError):
    """Raised when a worker no longer owns its ingestion lease."""


class DataQualityError(RuntimeError):
    """Raised when rejected records are not allowed by configuration."""


@dataclass(frozen=True, slots=True)
class IngestionResult:
    ingestion_id: UUID
    status: str
    rows_read: int
    rows_inserted: int
    rows_rejected: int


class IngestionService:
    """
    Execute a complete snapshot-to-PostgreSQL ingestion.

    Raw records, quarantine records and successful audit finalization
    are committed in one database transaction.
    """

    def __init__(
        self,
        database_engine: Engine = default_engine,
        storage: SnapshotStorage | None = None,
        lease_duration_seconds: int = 300,
    ) -> None:
        if lease_duration_seconds <= 0:
            raise ValueError("Lease duration must be positive.")

        self.engine = database_engine
        self.storage = storage or SnapshotStorage.from_config()
        self.lease_duration_seconds = lease_duration_seconds

    @staticmethod
    def _json_safe(value: Any) -> Any:
        """Convert source values into valid JSON-compatible values."""

        if value is None or isinstance(value, (str, int, bool)):
            return value

        if isinstance(value, float):
            return value if math.isfinite(value) else None

        if isinstance(value, Decimal):
            return str(value)

        if isinstance(value, (datetime, date, time)):
            return value.isoformat()

        if isinstance(value, dict):
            return {
                str(key): IngestionService._json_safe(item)
                for key, item in value.items()
            }

        if isinstance(value, (list, tuple)):
            return [IngestionService._json_safe(item) for item in value]

        if hasattr(value, "item"):
            return IngestionService._json_safe(value.item())

        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass

        return str(value)

    @classmethod
    def _json_dumps(cls, value: Any) -> str:
        return json.dumps(
            cls._json_safe(value),
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )

    @staticmethod
    def _raw_value(value: Any) -> str | None:
        """Preserve source values as text for the raw layer."""

        if value is None:
            return None

        if isinstance(value, (dict, list, tuple)):
            return json.dumps(value, ensure_ascii=False)

        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass

        return str(value)

    @staticmethod
    def _issue_payload(issue: ValidationIssue) -> dict:
        return {
            "column_name": issue.column_name,
            "rule": issue.rule,
            "severity": issue.severity,
            "message": issue.message,
            "value": IngestionService._json_safe(issue.value),
        }

    def _load_context(
        self,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int,
    ):
        """Load and verify the registered ingestion and snapshot."""

        with self.engine.connect() as connection:
            row = (
                connection.execute(
                    text("""
                        SELECT
                            r.ingestion_id,
                            r.status AS ingestion_status,
                            r.worker_id AS ingestion_worker_id,
                            r.file_checksum AS ingestion_checksum,
                            r.config_checksum,
                            r.schema_name,
                            r.schema_version,
                            r.attempt_number,

                            l.worker_id AS lease_worker_id,
                            l.lease_generation,
                            l.status AS lease_status,
                            l.lease_expires_at > clock_timestamp()
                                AS lease_valid,

                            s.snapshot_id,
                            s.status AS snapshot_status,
                            s.storage_path,
                            s.file_format,
                            s.file_checksum AS snapshot_checksum,
                            s.size_bytes

                        FROM audit.ingestion_runs AS r

                        JOIN audit.ingestion_leases AS l
                          ON l.ingestion_id = r.ingestion_id

                        JOIN audit.ingestion_snapshot_usage AS u
                          ON u.ingestion_id = r.ingestion_id

                        JOIN audit.ingestion_snapshots AS s
                          ON s.snapshot_id = u.snapshot_id

                        WHERE r.ingestion_id = :ingestion_id
                    """),
                    {"ingestion_id": ingestion_id},
                )
                .mappings()
                .one_or_none()
            )

        if row is None:
            raise ValueError(f"Registered ingestion was not found: {ingestion_id}")

        if row["ingestion_status"] != "running":
            raise RuntimeError(f"Ingestion is not running: {row['ingestion_status']}")

        if (
            row["ingestion_worker_id"] != worker_id
            or row["lease_worker_id"] != worker_id
            or row["lease_generation"] != lease_generation
            or row["lease_status"] != "active"
            or not row["lease_valid"]
        ):
            raise LeaseLostError("Worker does not own a valid ingestion lease.")

        if row["snapshot_status"] != "available":
            raise RuntimeError(f"Snapshot is not available: {row['snapshot_status']}")

        if row["ingestion_checksum"] != row["snapshot_checksum"]:
            raise ValueError("Ingestion and snapshot checksums do not match.")

        return row

    def _verify_snapshot(self, metadata) -> Path:
        """Verify the immutable snapshot before reading it."""

        snapshot_path = Path(metadata["storage_path"])

        if snapshot_path.is_symlink():
            raise ValueError("Snapshot symlinks are not supported.")

        resolved_path = snapshot_path.resolve(strict=True)
        objects_directory = self.storage.objects_directory.resolve()

        if resolved_path.parent != objects_directory:
            raise ValueError("Snapshot path is outside the managed objects directory.")

        if not resolved_path.is_file():
            raise ValueError("Snapshot is not a regular file.")

        if resolved_path.suffix.lower() != f".{metadata['file_format']}":
            raise ValueError("Snapshot extension does not match its format.")

        if resolved_path.stat().st_size != metadata["size_bytes"]:
            raise ValueError("Snapshot size verification failed.")

        actual_checksum = calculate_checksum(resolved_path)

        if actual_checksum != metadata["snapshot_checksum"]:
            raise ValueError("Snapshot checksum verification failed.")

        return resolved_path

    @staticmethod
    def _load_schema_and_config(bundle, metadata):
        """Load the registered source configuration and dataset schema."""

        source_config = bundle.source.data

        if bundle.config_checksum != metadata["config_checksum"]:
            raise ValueError(
                "Current configuration checksum differs from the "
                "configuration registered for this ingestion."
            )

        if source_config.format != metadata["file_format"]:
            raise ValueError("Configured source format does not match the snapshot.")

        schema_name = metadata["schema_name"]

        if not re.fullmatch(r"[A-Za-z0-9_-]+", schema_name):
            raise ValueError("Invalid registered schema name.")

        if source_config.schema_name != schema_name:
            raise ValueError("Registered schema name does not match config.")

        if str(source_config.schema_version) != str(metadata["schema_version"]):
            raise ValueError("Registered schema version does not match config.")

        schema_path = BASE_DIR / "config" / "schemas" / f"{schema_name}.yaml"

        schema = load_schema(schema_path)

        if schema["dataset"]["name"] != schema_name:
            raise ValueError("Loaded schema name does not match registration.")

        if str(schema["dataset"]["version"]) != str(metadata["schema_version"]):
            raise ValueError("Loaded schema version does not match registration.")

        return source_config, schema

    def _renew_lease(
        self,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int,
    ) -> None:
        """Renew an active lease using an independent database transaction."""

        with self.engine.begin() as connection:
            result = connection.execute(
                text("""
                    UPDATE audit.ingestion_leases
                    SET
                        last_activity_at = clock_timestamp(),
                        lease_expires_at = clock_timestamp()
                            + make_interval(secs => :lease_seconds)
                    WHERE ingestion_id = :ingestion_id
                      AND worker_id = :worker_id
                      AND lease_generation = :lease_generation
                      AND status = 'active'
                      AND lease_expires_at > clock_timestamp()
                    RETURNING ingestion_id
                """),
                {
                    "ingestion_id": ingestion_id,
                    "worker_id": worker_id,
                    "lease_generation": lease_generation,
                    "lease_seconds": self.lease_duration_seconds,
                },
            )

            if result.scalar_one_or_none() is None:
                raise LeaseLostError(
                    "Worker lease expired or was revoked during ingestion."
                )

            connection.execute(
                text("""
                    UPDATE audit.ingestion_runs
                    SET last_activity_at = clock_timestamp()
                    WHERE ingestion_id = :ingestion_id
                      AND status = 'running'
                      AND worker_id = :worker_id
                """),
                {
                    "ingestion_id": ingestion_id,
                    "worker_id": worker_id,
                },
            )

    def _build_duplicate_customer_index(
        self,
        connection,
        source_path: Path,
        source_config,
        schema: dict,
        batch_size: int,
    ) -> set[str]:
        """Find customer IDs occurring more than once across the source."""

        connection.execute(
            text("""
                CREATE TEMPORARY TABLE ingestion_customer_id_counts (
                    customer_id TEXT PRIMARY KEY,
                    occurrence_count BIGINT NOT NULL
                ) ON COMMIT DROP
            """)
        )

        insert_sql = text("""
            INSERT INTO pg_temp.ingestion_customer_id_counts (
                customer_id,
                occurrence_count
            )
            VALUES (:customer_id, 1)
            ON CONFLICT (customer_id)
            DO UPDATE SET
                occurrence_count =
                    ingestion_customer_id_counts.occurrence_count + 1
        """)

        for batch in iter_source_batches(
            file_path=source_path,
            source_config=source_config,
            schema=schema,
            batch_size=batch_size,
        ):
            customer_ids = [
                {"customer_id": customer_id}
                for record in batch.records
                if isinstance(
                    customer_id := record.get("customerID"),
                    str,
                )
                and customer_id.strip()
            ]

            if customer_ids:
                connection.execute(insert_sql, customer_ids)

        duplicate_ids = (
            connection.execute(
                text("""
                SELECT customer_id
                FROM pg_temp.ingestion_customer_id_counts
                WHERE occurrence_count > 1
            """)
            )
            .scalars()
            .all()
        )

        return set(duplicate_ids)

    def _finalize_success(
        self,
        connection,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int,
        rows_read: int,
        rows_inserted: int,
        rows_rejected: int,
    ) -> None:
        """Finalize the audit only while the worker still owns its lease."""

        lease = (
            connection.execute(
                text("""
                    SELECT
                        l.worker_id,
                        l.lease_generation,
                        l.status AS lease_status,
                        l.lease_expires_at > clock_timestamp()
                            AS lease_valid,
                        r.status AS ingestion_status,
                        r.worker_id AS ingestion_worker_id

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

        if lease is None:
            raise LeaseLostError("Ingestion lease no longer exists.")

        if (
            lease["worker_id"] != worker_id
            or lease["ingestion_worker_id"] != worker_id
            or lease["lease_generation"] != lease_generation
            or lease["lease_status"] != "active"
            or not lease["lease_valid"]
            or lease["ingestion_status"] != "running"
        ):
            raise LeaseLostError("Worker lost lease ownership before finalization.")

        result = connection.execute(
            text("""
                UPDATE audit.ingestion_runs
                SET
                    status = 'succeeded',
                    completed_at = clock_timestamp(),
                    last_activity_at = clock_timestamp(),
                    rows_read = :rows_read,
                    rows_inserted = :rows_inserted,
                    rows_rejected = :rows_rejected,
                    error_message = NULL,
                    error_code = NULL,
                    next_retry_at = NULL

                WHERE ingestion_id = :ingestion_id
                  AND status = 'running'
            """),
            {
                "ingestion_id": ingestion_id,
                "rows_read": rows_read,
                "rows_inserted": rows_inserted,
                "rows_rejected": rows_rejected,
            },
        )

        if result.rowcount != 1:
            raise RuntimeError("Ingestion audit finalization failed.")

        connection.execute(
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

    @staticmethod
    def _failure_metadata(exc: Exception) -> tuple[str, bool]:
        """Classify processing failures and retry eligibility."""

        if isinstance(exc, DataQualityError):
            return "data_quality_failure", False

        if isinstance(
            exc,
            (OperationalError, TimeoutError, ConnectionError),
        ):
            return "transient_database_or_connection_failure", True

        if isinstance(exc, (FileNotFoundError, ValueError, TypeError)):
            return "source_or_configuration_failure", False

        if isinstance(exc, SQLAlchemyError):
            return "database_failure", False

        return "ingestion_processing_failure", False

    def _mark_failed(
        self,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int,
        rows_read: int,
        exc: Exception,
        bundle,
    ) -> None:
        """
        Record failure after the main load transaction has rolled back.

        A worker that has lost its lease is not allowed to finalize failure.
        """

        error_code, transient = self._failure_metadata(exc)
        error_message = (f"{type(exc).__name__}: {exc!s}")[:2000]

        with self.engine.begin() as connection:
            lease = (
                connection.execute(
                    text("""
                        SELECT
                            l.worker_id,
                            l.lease_generation,
                            l.status AS lease_status,
                            l.lease_expires_at > clock_timestamp()
                                AS lease_valid,
                            r.status AS ingestion_status,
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

            if lease is None:
                return

            if (
                lease["worker_id"] != worker_id
                or lease["lease_generation"] != lease_generation
                or lease["lease_status"] != "active"
                or not lease["lease_valid"]
                or lease["ingestion_status"] != "running"
            ):
                return

            retry_delay = None

            if transient and bundle is not None:
                ingestion_config = bundle.ingestion.data
                attempt_number = lease["attempt_number"]

                if attempt_number <= ingestion_config.max_retries:
                    retry_delays = ingestion_config.retry_backoff_seconds

                    if retry_delays:
                        retry_delay = retry_delays[
                            min(
                                attempt_number - 1,
                                len(retry_delays) - 1,
                            )
                        ]

            connection.execute(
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
                """),
                {
                    "ingestion_id": ingestion_id,
                    "rows_read": rows_read,
                    "error_code": error_code,
                    "error_message": error_message,
                    "retry_delay": retry_delay,
                },
            )

            connection.execute(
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

    def process(
        self,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int = 1,
    ) -> IngestionResult:
        """Process one registered and available source snapshot."""

        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id cannot be empty.")

        if len(worker_id) > 100:
            raise ValueError("worker_id cannot exceed 100 characters.")

        if lease_generation < 1:
            raise ValueError("lease_generation must be positive.")

        rows_read = 0
        rows_inserted = 0
        rows_rejected = 0
        bundle = None

        try:
            bundle = load_config_bundle()

            metadata = self._load_context(
                ingestion_id,
                worker_id,
                lease_generation,
            )

            source_path = self._verify_snapshot(metadata)

            source_config, schema = self._load_schema_and_config(
                bundle,
                metadata,
            )

            with self.engine.begin() as connection:
                # Verify worker ownership before starting the load.
                lease = (
                    connection.execute(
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
                        """),
                        {"ingestion_id": ingestion_id},
                    )
                    .mappings()
                    .one_or_none()
                )

                if (
                    lease is None
                    or lease["worker_id"] != worker_id
                    or lease["lease_generation"] != lease_generation
                    or lease["lease_status"] != "active"
                    or not lease["lease_valid"]
                    or lease["ingestion_status"] != "running"
                ):
                    raise LeaseLostError(
                        "Worker does not own a valid lease at load start."
                    )

                # First pass: identify every duplicate customer ID
                # across the complete source snapshot.
                duplicate_customer_ids = self._build_duplicate_customer_index(
                    connection=connection,
                    source_path=source_path,
                    source_config=source_config,
                    schema=schema,
                    batch_size=bundle.ingestion.data.batch_size,
                )

                # Second pass: validate and load records in batches.
                for batch in iter_source_batches(
                    file_path=source_path,
                    source_config=source_config,
                    schema=schema,
                    batch_size=bundle.ingestion.data.batch_size,
                ):
                    raw_rows, quarantine_rows, batch_count = self._prepare_batch(
                        batch=batch,
                        schema=schema,
                        ingestion_id=ingestion_id,
                        schema_name=metadata["schema_name"],
                        schema_version=str(metadata["schema_version"]),
                        duplicate_customer_ids=duplicate_customer_ids,
                    )

                    if raw_rows:
                        connection.execute(
                            text(RAW_INSERT_SQL),
                            raw_rows,
                        )

                    if quarantine_rows:
                        connection.execute(
                            text(QUARANTINE_INSERT_SQL),
                            quarantine_rows,
                        )

                    rows_read += batch_count
                    rows_inserted += len(raw_rows)
                    rows_rejected += len(quarantine_rows)

                    # Renew the lease through an independent connection.
                    self._renew_lease(
                        ingestion_id,
                        worker_id,
                        lease_generation,
                    )

                if (
                    not bundle.ingestion.data.allow_partial_success
                    and rows_rejected > 0
                ):
                    raise DataQualityError(
                        f"Ingestion rejected {rows_rejected} records. "
                        "Partial success is disabled."
                    )

                # Commit data and successful audit finalization atomically.
                self._finalize_success(
                    connection=connection,
                    ingestion_id=ingestion_id,
                    worker_id=worker_id,
                    lease_generation=lease_generation,
                    rows_read=rows_read,
                    rows_inserted=rows_inserted,
                    rows_rejected=rows_rejected,
                )

            return IngestionResult(
                ingestion_id=ingestion_id,
                status="succeeded",
                rows_read=rows_read,
                rows_inserted=rows_inserted,
                rows_rejected=rows_rejected,
            )

        except LeaseLostError:
            # A stale worker must never change audit state.
            raise

        except Exception as exc:
            # The main transaction has rolled back before this point.
            try:
                self._mark_failed(
                    ingestion_id=ingestion_id,
                    worker_id=worker_id,
                    lease_generation=lease_generation,
                    rows_read=rows_read,
                    exc=exc,
                    bundle=bundle,
                )
            except SQLAlchemyError:
                # Recovery handles unfinished ingestion if PostgreSQL
                # is unavailable while recording the failure.
                pass

            raise

    def _prepare_batch(
        self,
        batch,
        schema: dict,
        ingestion_id: UUID,
        schema_name: str,
        schema_version: str,
        duplicate_customer_ids: set[str],
    ) -> tuple[list[dict], list[dict], int]:
        """Validate a batch and prepare raw and quarantine parameters."""

        validation = validate_dataframe(batch.data, schema)

        row_issues = defaultdict(list)

        for issue in validation.issues:
            if issue.row_index is not None:
                row_issues[issue.row_index].append(self._issue_payload(issue))

        rejected_indexes = set(validation.rejected_row_indexes)

        # Reject every occurrence of IDs duplicated anywhere in the source.
        for record, row_number in zip(
            batch.records,
            batch.source_row_numbers,
            strict=True,
        ):
            customer_id = record.get("customerID")

            if (
                not isinstance(customer_id, str)
                or customer_id not in duplicate_customer_ids
            ):
                continue

            rejected_indexes.add(row_number)

            has_unique_issue = any(
                issue["column_name"] == "customerID" and issue["rule"] == "unique"
                for issue in row_issues[row_number]
            )

            if not has_unique_issue:
                row_issues[row_number].append(
                    {
                        "column_name": "customerID",
                        "rule": "unique",
                        "severity": "ERROR",
                        "message": (
                            "Duplicate customerID found across "
                            "the complete ingestion source."
                        ),
                        "value": customer_id,
                    }
                )

        raw_rows = []
        quarantine_rows = []

        for record, row_number, location in zip(
            batch.records,
            batch.source_row_numbers,
            batch.source_locations,
            strict=True,
        ):
            if row_number in rejected_indexes:
                quarantine_rows.append(
                    {
                        "ingestion_id": ingestion_id,
                        "source_row_number": row_number,
                        "schema_name": schema_name,
                        "schema_version": schema_version,
                        "raw_record": self._json_dumps(record),
                        "validation_issues": self._json_dumps(row_issues[row_number]),
                        "source_location": self._json_dumps(location),
                    }
                )
            else:
                raw_row = {
                    "ingestion_id": ingestion_id,
                }

                for column in RAW_COLUMNS:
                    raw_row[column] = self._raw_value(record.get(column))

                raw_rows.append(raw_row)

        return raw_rows, quarantine_rows, len(batch.records)
