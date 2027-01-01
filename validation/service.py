import json
import logging
from dataclasses import replace
from uuid import UUID

from sqlalchemy.engine import Engine

from config.database import engine as default_engine
from config.schema_resolver import resolve_schema
from validation.engine import validate_batch
from validation.models import (
    BronzeValidationIssue,
    ValidationSummary,
)
from validation.repository import ValidationRepository

logger = logging.getLogger(__name__)

RULESET_VERSION = "1.0"
DEFAULT_BATCH_SIZE = 1000


class ValidationService:
    """Coordinate Bronze validation and quality-result persistence."""

    def __init__(
        self,
        database_engine: Engine = default_engine,
        repository: ValidationRepository | None = None,
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> None:
        if (
            isinstance(batch_size, bool)
            or not isinstance(batch_size, int)
            or batch_size <= 0
        ):
            raise ValueError("batch_size must be a positive integer.")

        self.engine = database_engine
        self.repository = repository or ValidationRepository(database_engine)
        self.batch_size = batch_size

    @staticmethod
    def _dataset_issue_key(
        issue: BronzeValidationIssue,
    ) -> tuple:
        """Build a deterministic identity for dataset-level issues."""

        serialized_value = json.dumps(
            issue.value,
            sort_keys=True,
            ensure_ascii=False,
            default=str,
        )

        return (
            issue.rule,
            issue.column_name,
            issue.severity,
            issue.message,
            serialized_value,
        )

    @staticmethod
    def _resolve_expected_version(raw_version: object) -> int:
        """Validate and normalize the registered schema version."""

        if isinstance(raw_version, bool):
            raise TypeError("Registered schema version must be a positive integer.")

        if isinstance(raw_version, int):
            expected_version = raw_version
        elif isinstance(raw_version, str) and raw_version.isdecimal():
            expected_version = int(raw_version)
        else:
            raise ValueError("Registered schema version must be a positive integer.")

        if expected_version < 1:
            raise ValueError("Registered schema version must be a positive integer.")

        return expected_version

    def process(self, ingestion_id: UUID) -> ValidationSummary:
        """Validate all Bronze records belonging to an ingestion."""

        metadata = self.repository.get_ingestion_metadata(ingestion_id)

        expected_version = self._resolve_expected_version(metadata["schema_version"])

        resolved = resolve_schema(
            schema_name=metadata["schema_name"],
            expected_version=expected_version,
        )

        validation_run_id = self.repository.create_validation_run(
            ingestion_id=ingestion_id,
            schema_name=resolved.name,
            schema_version=str(resolved.version),
            ruleset_version=RULESET_VERSION,
            schema_checksum=resolved.checksum,
        )

        records_evaluated = 0
        records_accepted = 0
        records_rejected = 0

        dataset_issues: dict[tuple, BronzeValidationIssue] = {}

        last_record_id = 0

        try:
            while True:
                records = self.repository.get_bronze_batch(
                    ingestion_id=ingestion_id,
                    last_record_id=last_record_id,
                    batch_size=self.batch_size,
                )

                if not records:
                    break

                next_record_id = records[-1].record_id

                if next_record_id <= last_record_id:
                    raise RuntimeError("Bronze pagination did not advance.")

                uniqueness_results = self.repository.get_uniqueness_results(
                    ingestion_id=ingestion_id,
                    records=records,
                    constraints=resolved.schema.get("constraints", []),
                )

                batch_result = validate_batch(
                    records=records,
                    schema=resolved.schema,
                    uniqueness_results=uniqueness_results,
                )

                for issue in batch_result.dataset_issues:
                    dataset_issues[self._dataset_issue_key(issue)] = issue

                record_only_result = replace(
                    batch_result,
                    dataset_issues=[],
                )

                with self.engine.begin() as connection:
                    self.repository.persist_validation_results(
                        connection=connection,
                        validation_run_id=validation_run_id,
                        batch_result=record_only_result,
                    )

                # Update counters only after successful persistence.
                records_evaluated += batch_result.records_evaluated
                records_accepted += batch_result.records_accepted
                records_rejected += batch_result.records_rejected

                last_record_id = next_record_id

            # An empty ingestion is a valid completed assessment.
            if records_evaluated == 0:
                empty_issue = BronzeValidationIssue(
                    record_id=None,
                    column_name=None,
                    rule="empty_dataset",
                    severity="INFO",
                    message=("No Bronze records were available for validation."),
                    value=None,
                )

                dataset_issues[self._dataset_issue_key(empty_issue)] = empty_issue

            with self.engine.begin() as connection:
                self.repository.persist_dataset_issues(
                    connection=connection,
                    validation_run_id=validation_run_id,
                    dataset_issues=list(dataset_issues.values()),
                )

            summary = ValidationSummary(
                records_evaluated=records_evaluated,
                records_accepted=records_accepted,
                records_rejected=records_rejected,
            )

            with self.engine.begin() as connection:
                self.repository.complete_validation_run(
                    connection=connection,
                    validation_run_id=validation_run_id,
                    summary=summary,
                )

            return summary

        except Exception as exc:
            try:
                self.repository.fail_validation_run(
                    validation_run_id=validation_run_id,
                    error_message=str(exc)[:4000],
                )
            except Exception:
                logger.exception(
                    "Could not mark validation run %s as FAILED.",
                    validation_run_id,
                )

            raise
