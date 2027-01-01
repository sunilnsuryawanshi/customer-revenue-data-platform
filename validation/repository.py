
import json
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from config.database import engine as default_engine
from validation.models import (
    BronzeRecord,
    ValidationBatchResult,
    ValidationSummary,
)


class ValidationRepository:
    """Handle database reads and writes for the validation service."""

    def __init__(self, database_engine: Engine = default_engine) -> None:
        self.engine = database_engine

    # ------------------------------------------------------------------
    # Ingestion metadata
    # ------------------------------------------------------------------

    def get_ingestion_metadata(self, ingestion_id: UUID) -> dict[str, Any]:
        """Retrieve metadata for a registered ingestion."""

        with self.engine.connect() as connection:
            row = (
                connection.execute(
                    text("""
                        SELECT
                            ingestion_id,
                            status,
                            schema_name,
                            schema_version,
                            config_checksum
                        FROM audit.ingestion_runs
                        WHERE ingestion_id = :ingestion_id
                    """),
                    {"ingestion_id": ingestion_id},
                )
                .mappings()
                .one_or_none()
            )

        if row is None:
            raise ValueError(f"Ingestion was not found: {ingestion_id}")

        metadata = dict(row)

        if metadata["status"] != "succeeded":
            raise RuntimeError(
                "Validation requires a successfully completed ingestion. "
                f"Current status: {metadata['status']}"
            )

        if not metadata["schema_name"] or metadata["schema_version"] is None:
            raise ValueError(
                "Ingestion is missing registered schema metadata."
            )

        return metadata

    # ------------------------------------------------------------------
    # Bronze retrieval
    # ------------------------------------------------------------------

    def get_bronze_batch(
        self,
        ingestion_id: UUID,
        last_record_id: int = 0,
        batch_size: int = 500,
    ) -> list[BronzeRecord]:
        """Retrieve the next Bronze batch using keyset pagination."""

        if last_record_id < 0:
            raise ValueError("last_record_id cannot be negative.")

        if batch_size <= 0:
            raise ValueError("batch_size must be positive.")

        with self.engine.connect() as connection:
            rows = (
                connection.execute(
                    text("""
                        SELECT record_id, raw_data
                        FROM bronze.source_records
                        WHERE ingestion_id = :ingestion_id
                          AND record_id > :last_record_id
                        ORDER BY record_id
                        LIMIT :batch_size
                    """),
                    {
                        "ingestion_id": ingestion_id,
                        "last_record_id": last_record_id,
                        "batch_size": batch_size,
                    },
                )
                .mappings()
                .all()
            )

        records: list[BronzeRecord] = []

        for row in rows:
            raw_data = row["raw_data"]

            if not isinstance(raw_data, dict):
                raise TypeError(
                    f"Bronze record {row['record_id']} "
                    "does not contain a JSON object."
                )

            records.append(
                BronzeRecord(
                    record_id=row["record_id"],
                    raw_data=raw_data,
                )
            )

        return records

    # ------------------------------------------------------------------
    # Uniqueness detection
    # ------------------------------------------------------------------

    def get_uniqueness_results(
        self,
        ingestion_id: UUID,
        records: list[BronzeRecord],
        constraints: list[dict[str, Any]],
    ) -> dict[int, list[str]]:
        """Find duplicates across the complete ingestion.

        Only records in the supplied batch are returned, but candidates
        are compared against every Bronze record belonging to the ingestion.
        """

        if not records or not constraints:
            return {}

        record_ids = [record.record_id for record in records]

        if len(record_ids) != len(set(record_ids)):
            raise ValueError(
                "Bronze record IDs must be unique within a batch."
            )

        uniqueness_results: dict[int, list[str]] = {}

        with self.engine.connect() as connection:
            for constraint in constraints:
                constraint_name = constraint.get("name")
                columns = constraint.get("columns")

                if (
                    not isinstance(constraint_name, str)
                    or not constraint_name.strip()
                ):
                    raise ValueError(
                        "Unique constraint must have a valid name."
                    )

                if (
                    not isinstance(columns, list)
                    or not columns
                    or any(
                        not isinstance(column, str) or not column.strip()
                        for column in columns
                    )
                ):
                    raise ValueError(
                        f"Unique constraint '{constraint_name}' "
                        "must contain valid column names."
                    )

                if len(columns) != len(set(columns)):
                    raise ValueError(
                        f"Unique constraint '{constraint_name}' "
                        "contains duplicate column names."
                    )

                parameters: dict[str, Any] = {
                    "ingestion_id": ingestion_id,
                    "record_ids": record_ids,
                }

                matching_conditions: list[str] = []
                complete_key_conditions: list[str] = []

                for index, column_name in enumerate(columns):
                    parameter_name = f"column_{index}"
                    parameters[parameter_name] = column_name

                    candidate_json_value = (
                        "candidate.raw_data -> "
                        f"CAST(:{parameter_name} AS TEXT)"
                    )

                    duplicate_json_value = (
                        "duplicate.raw_data -> "
                        f"CAST(:{parameter_name} AS TEXT)"
                    )

                    matching_conditions.append(
                        f"{candidate_json_value} = {duplicate_json_value}"
                    )

                    complete_key_conditions.extend(
                        [
                            (
                                "NULLIF(regexp_replace("
                                "candidate.raw_data ->> "
                                f"CAST(:{parameter_name} AS TEXT), "
                                "'[[:space:]]', '', 'g'"
                                "), '') IS NOT NULL"
                            ),
                            (
                                "NULLIF(regexp_replace("
                                "duplicate.raw_data ->> "
                                f"CAST(:{parameter_name} AS TEXT), "
                                "'[[:space:]]', '', 'g'"
                                "), '') IS NOT NULL"
                            ),
                        ]
                    )

                conditions_sql = " AND ".join(
                    matching_conditions + complete_key_conditions
                )

                query = text(f"""
                    SELECT candidate.record_id
                    FROM bronze.source_records AS candidate
                    WHERE candidate.ingestion_id = :ingestion_id
                      AND candidate.record_id = ANY(:record_ids)
                      AND EXISTS (
                          SELECT 1
                          FROM bronze.source_records AS duplicate
                          WHERE duplicate.ingestion_id =
                                candidate.ingestion_id
                            AND duplicate.record_id <>
                                candidate.record_id
                            AND {conditions_sql}
                      )
                    ORDER BY candidate.record_id
                """)

                duplicate_ids = connection.execute(
                    query,
                    parameters,
                ).scalars().all()

                for record_id in duplicate_ids:
                    uniqueness_results.setdefault(
                        record_id, []
                    ).append(constraint_name)

        return uniqueness_results

    # ------------------------------------------------------------------
    # Validation run creation
    # ------------------------------------------------------------------

    def create_validation_run(
        self,
        ingestion_id: UUID,
        schema_name: str,
        schema_version: str,
        ruleset_version: str,
        schema_checksum: str,
    ) -> UUID:
        """Create and commit a new RUNNING validation execution."""

        if (
            not isinstance(schema_checksum, str)
            or len(schema_checksum) != 64
            or any(
                character not in "0123456789abcdefABCDEF"
                for character in schema_checksum
            )
        ):
            raise ValueError(
                "schema_checksum must be a valid SHA-256 checksum."
            )

        validation_run_id = uuid4()

        with self.engine.begin() as connection:
            connection.execute(
                text("""
                    INSERT INTO quality.validation_runs (
                        validation_run_id,
                        ingestion_id,
                        schema_name,
                        schema_version,
                        ruleset_version,
                        schema_checksum,
                        execution_status,
                        quality_status
                    )
                    VALUES (
                        :validation_run_id,
                        :ingestion_id,
                        :schema_name,
                        :schema_version,
                        :ruleset_version,
                        :schema_checksum,
                        'RUNNING',
                        'PENDING'
                    )
                """),
                {
                    "validation_run_id": validation_run_id,
                    "ingestion_id": ingestion_id,
                    "schema_name": schema_name,
                    "schema_version": str(schema_version),
                    "ruleset_version": ruleset_version,
                    "schema_checksum": schema_checksum,
                },
            )

        return validation_run_id

    # ------------------------------------------------------------------
    # Validation issue serialization
    # ------------------------------------------------------------------

    @staticmethod
    def _serialize_observed_value(value: Any) -> str | None:
        """Serialize an issue value for PostgreSQL JSONB."""

        if value is None:
            return None

        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )

    # ------------------------------------------------------------------
    # Record-level result persistence
    # ------------------------------------------------------------------

    def persist_validation_results(
        self,
        connection: Connection,
        validation_run_id: UUID,
        batch_result: ValidationBatchResult,
    ) -> None:
        """Persist record outcomes and their issues for one batch.

        Dataset-level issues are deliberately handled separately.
        The caller owns the transaction.
        """

        if batch_result.dataset_issues:
            raise ValueError(
                "Dataset-level issues must be persisted separately."
            )

        for record_result in batch_result.record_results:
            inserted_result = connection.execute(
                text("""
                    INSERT INTO quality.record_quality_results (
                        validation_run_id,
                        record_id,
                        outcome
                    )
                    VALUES (
                        :validation_run_id,
                        :record_id,
                        :outcome
                    )
                    RETURNING result_id
                """),
                {
                    "validation_run_id": validation_run_id,
                    "record_id": record_result.record_id,
                    "outcome": record_result.outcome,
                },
            )

            result_id = inserted_result.scalar_one()

            for issue in record_result.issues:
                connection.execute(
                    text("""
                        INSERT INTO quality.validation_issues (
                            result_id,
                            column_name,
                            rule,
                            severity,
                            message,
                            observed_value
                        )
                        VALUES (
                            :result_id,
                            :column_name,
                            :rule,
                            :severity,
                            :message,
                            CAST(:observed_value AS JSONB)
                        )
                    """),
                    {
                        "result_id": result_id,
                        "column_name": issue.column_name,
                        "rule": issue.rule,
                        "severity": issue.severity,
                        "message": issue.message,
                        "observed_value": (
                            self._serialize_observed_value(issue.value)
                        ),
                    },
                )

    # ------------------------------------------------------------------
    # Dataset-level issue persistence
    # ------------------------------------------------------------------

    def persist_dataset_issues(
        self,
        connection: Connection,
        validation_run_id: UUID,
        dataset_issues: list,
    ) -> None:
        """Persist dataset-level issues once for a validation run."""

        for issue in dataset_issues:
            if issue.record_id is not None or issue.column_name is not None:
                raise ValueError(
                    "Dataset-level issues cannot reference a record "
                    "or column."
                )

            connection.execute(
                text("""
                    INSERT INTO quality.validation_issues (
                        validation_run_id,
                        result_id,
                        column_name,
                        rule,
                        severity,
                        message,
                        observed_value
                    )
                    VALUES (
                        :validation_run_id,
                        NULL,
                        NULL,
                        :rule,
                        :severity,
                        :message,
                        CAST(:observed_value AS JSONB)
                    )
                """),
                {
                    "validation_run_id": validation_run_id,
                    "rule": issue.rule,
                    "severity": issue.severity,
                    "message": issue.message,
                    "observed_value": (
                        self._serialize_observed_value(issue.value)
                    ),
                },
            )

    # ------------------------------------------------------------------
    # Validation run completion
    # ------------------------------------------------------------------

    def complete_validation_run(
        self,
        connection: Connection,
        validation_run_id: UUID,
        summary: ValidationSummary,
    ) -> None:
        """Complete a validation run within the caller's transaction."""

        if (
            summary.records_evaluated < 0
            or summary.records_accepted < 0
            or summary.records_rejected < 0
        ):
            raise ValueError(
                "Validation record counts cannot be negative."
            )

        if (
            summary.records_evaluated
            != summary.records_accepted + summary.records_rejected
        ):
            raise ValueError(
                "Evaluated records must equal accepted plus rejected records."
            )

        result = connection.execute(
            text("""
                UPDATE quality.validation_runs
                SET
                    execution_status = 'COMPLETED',
                    quality_status = :quality_status,
                    records_evaluated = :records_evaluated,
                    records_accepted = :records_accepted,
                    records_rejected = :records_rejected,
                    completed_at = clock_timestamp(),
                    error_message = NULL
                WHERE validation_run_id = :validation_run_id
                  AND execution_status = 'RUNNING'
            """),
            {
                "validation_run_id": validation_run_id,
                "quality_status": summary.quality_status,
                "records_evaluated": summary.records_evaluated,
                "records_accepted": summary.records_accepted,
                "records_rejected": summary.records_rejected,
            },
        )

        if result.rowcount != 1:
            raise ValueError(
                "Validation run does not exist or is not RUNNING."
            )

    # ------------------------------------------------------------------
    # Validation run failure
    # ------------------------------------------------------------------

    def fail_validation_run(
        self,
        validation_run_id: UUID,
        error_message: str,
    ) -> None:
        """Mark a validation execution as FAILED in a separate transaction."""

        if not error_message or not error_message.strip():
            raise ValueError("error_message cannot be empty.")

        with self.engine.begin() as connection:
            result = connection.execute(
                text("""
                    UPDATE quality.validation_runs
                    SET
                        execution_status = 'FAILED',
                        quality_status = 'PENDING',
                        completed_at = clock_timestamp(),
                        error_message = :error_message
                    WHERE validation_run_id = :validation_run_id
                      AND execution_status = 'RUNNING'
                """),
                {
                    "validation_run_id": validation_run_id,
                    "error_message": error_message,
                },
            )

            if result.rowcount != 1:
                raise ValueError(
                    "Validation run does not exist or is not RUNNING."
                )
