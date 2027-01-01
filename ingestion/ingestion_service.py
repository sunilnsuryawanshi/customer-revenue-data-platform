import json
import logging
import math
import re
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from config.config_loader import BASE_DIR, load_config_bundle
from config.database import engine as default_engine
from config.schema_loader import load_schema
from ingestion.adapters import FileSourceAdapter
from ingestion.retry_manager import RetryManager
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.source_reader import calculate_checksum

logger = logging.getLogger(__name__)


class LeaseLostError(RuntimeError):
    """Raised when a worker no longer owns its ingestion lease."""


@dataclass(frozen=True, slots=True)
class IngestionResult:
    ingestion_id: UUID
    status: str
    rows_read: int
    rows_inserted: int
    rows_rejected: int


class IngestionService:
    """Extract immutable source snapshots and persist records in Bronze.

    Bronze persistence and successful ingestion audit finalization are
    committed atomically. Business validation is performed downstream.
    """

    def __init__(
        self,
        database_engine: Engine = default_engine,
        storage: SnapshotStorage | None = None,
        lease_duration_seconds: int = 300,
        retry_manager: RetryManager | None = None,
    ) -> None:
        if lease_duration_seconds <= 0:
            raise ValueError("Lease duration must be positive.")

        self.engine = database_engine
        self.storage = storage or SnapshotStorage.from_config()
        self.lease_duration_seconds = lease_duration_seconds
        self.retry_manager = retry_manager or RetryManager(
            database_engine=database_engine,
            lease_duration_seconds=lease_duration_seconds,
        )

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
                            l.worker_id AS lease_worker_id,
                            l.lease_generation,
                            l.status AS lease_status,
                            l.lease_expires_at > clock_timestamp()
                                AS lease_valid,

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

        if metadata["file_format"] not in source_config.supported_formats:
            raise ValueError(
                "Snapshot format is not supported by the configured source."
            )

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

    def process(
        self,
        ingestion_id: UUID,
        worker_id: str,
        lease_generation: int = 1,
    ) -> IngestionResult:
        """Extract source records and persist them in the Bronze layer."""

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

        logger.info(
            "Ingestion started | ingestion_id=%s | worker_id=%s | "
            "lease_generation=%s",
            ingestion_id,
            worker_id,
            lease_generation,
        )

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

            source_adapter = FileSourceAdapter(
                file_path=source_path,
                source_config=source_config,
                schema=schema,
                batch_size=bundle.ingestion.data.batch_size,
            )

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

                # Persist every successfully extracted source record in Bronze.
                # Business validation is performed downstream.
                for batch in source_adapter.iter_batches():
                    bronze_rows = [
                        {
                            "ingestion_id": ingestion_id,
                            "source_record_number": source_record_number,
                            "raw_data": self._json_dumps(record),
                        }
                        for record, source_record_number in zip(
                            batch.records,
                            batch.source_row_numbers,
                            strict=True,
                        )
                    ]

                    if bronze_rows:
                        connection.execute(
                            text("""
                                INSERT INTO bronze.source_records (
                                    ingestion_id,
                                    source_record_number,
                                    raw_data
                                )
                                VALUES (
                                    :ingestion_id,
                                    :source_record_number,
                                    CAST(:raw_data AS JSONB)
                                )
                            """),
                            bronze_rows,
                        )

                    rows_read += len(batch.records)
                    rows_inserted += len(bronze_rows)

                    self._renew_lease(
                        ingestion_id,
                        worker_id,
                        lease_generation,
                    )

                # Quality rejections are tracked by the downstream quality stage.
                rows_rejected = 0

                # Commit Bronze data and successful audit finalization atomically.
                self._finalize_success(
                    connection=connection,
                    ingestion_id=ingestion_id,
                    worker_id=worker_id,
                    lease_generation=lease_generation,
                    rows_read=rows_read,
                    rows_inserted=rows_inserted,
                    rows_rejected=rows_rejected,
                )

            result = IngestionResult(
                ingestion_id=ingestion_id,
                status="succeeded",
                rows_read=rows_read,
                rows_inserted=rows_inserted,
                rows_rejected=rows_rejected,
            )

            logger.info(
                "Ingestion completed | ingestion_id=%s | status=%s | "
                "rows_read=%s | rows_inserted=%s | rows_rejected=%s",
                ingestion_id,
                result.status,
                rows_read,
                rows_inserted,
                rows_rejected,
            )

            return result

        except LeaseLostError as exc:
            logger.warning(
                "Ingestion lease lost | ingestion_id=%s | worker_id=%s | "
                "lease_generation=%s | error=%s",
                ingestion_id,
                worker_id,
                lease_generation,
                exc,
            )

            # A stale worker must never change audit state.
            raise

        except Exception as exc:
            logger.exception(
                "Ingestion failed | ingestion_id=%s | worker_id=%s | "
                "lease_generation=%s | rows_read=%s",
                ingestion_id,
                worker_id,
                lease_generation,
                rows_read,
            )

            # The main load transaction has rolled back before this point.
            # RetryManager owns failure classification, retry scheduling,
            # audit persistence and lease revocation.
            try:
                self.retry_manager.record_failure(
                    ingestion_id=ingestion_id,
                    worker_id=worker_id,
                    lease_generation=lease_generation,
                    rows_read=rows_read,
                    exc=exc,
                    config_bundle=bundle,
                )
            except SQLAlchemyError:
                # Recovery handles unfinished ingestion if PostgreSQL
                # is unavailable while recording the failure.
                pass

            raise