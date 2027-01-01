from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

import validation.service as service_module
from validation.models import (
    BronzeRecord,
    BronzeValidationIssue,
    RecordValidationResult,
    ValidationBatchResult,
    ValidationSummary,
)
from validation.service import ValidationService


class FakeEngine:
    """Provide a lightweight transaction context for service tests."""

    def begin(self):
        return nullcontext(MagicMock())


@pytest.fixture
def ingestion_id():
    return uuid4()


@pytest.fixture
def validation_run_id():
    return uuid4()


@pytest.fixture
def resolved_schema():
    return SimpleNamespace(
        name="customers",
        version=1,
        checksum="a" * 64,
        schema={
            "dataset": {
                "name": "customers",
                "version": 1,
            },
            "columns": [],
            "constraints": [],
        },
    )


@pytest.fixture
def repository():
    return MagicMock()


@pytest.fixture
def service(repository):
    return ValidationService(
        database_engine=FakeEngine(),
        repository=repository,
        batch_size=2,
    )


@pytest.fixture
def configure_service(
    repository,
    ingestion_id,
    validation_run_id,
    resolved_schema,
    monkeypatch,
):
    repository.get_ingestion_metadata.return_value = {
        "status": "succeeded",
        "schema_name": "customers",
        "schema_version": 1,
    }

    repository.create_validation_run.return_value = validation_run_id

    monkeypatch.setattr(
        service_module,
        "resolve_schema",
        lambda **kwargs: resolved_schema,
    )

    return resolved_schema


def test_successful_validation_across_multiple_batches(
    service,
    repository,
    ingestion_id,
    validation_run_id,
    configure_service,
    monkeypatch,
):
    first_batch = [
        BronzeRecord(1, {"customer_id": "C001"}),
        BronzeRecord(2, {"customer_id": "C002"}),
    ]

    second_batch = [
        BronzeRecord(3, {"customer_id": "C003"}),
    ]

    repository.get_bronze_batch.side_effect = [
        first_batch,
        second_batch,
        [],
    ]

    monkeypatch.setattr(
        service_module,
        "validate_batch",
        lambda records, schema, uniqueness_results: ValidationBatchResult(
            record_results=[
                RecordValidationResult(
                    record_id=record.record_id,
                    outcome="ACCEPTED",
                )
                for record in records
            ]
        ),
    )

    summary = service.process(ingestion_id)

    assert summary == ValidationSummary(
        records_evaluated=3,
        records_accepted=3,
        records_rejected=0,
    )
    assert summary.quality_status == "PASSED"

    assert repository.get_bronze_batch.call_count == 3
    assert repository.persist_validation_results.call_count == 2
    assert repository.persist_dataset_issues.call_count == 1
    assert repository.complete_validation_run.call_count == 1
    repository.fail_validation_run.assert_not_called()

    repository.create_validation_run.assert_called_once_with(
        ingestion_id=ingestion_id,
        schema_name="customers",
        schema_version="1",
        ruleset_version=service_module.RULESET_VERSION,
        schema_checksum="a" * 64,
    )

    repository.complete_validation_run.assert_called_once()
    completed_summary = repository.complete_validation_run.call_args.kwargs["summary"]
    assert completed_summary == summary


def test_partial_acceptance_and_rejection(
    service,
    repository,
    ingestion_id,
    configure_service,
    monkeypatch,
):
    records = [
        BronzeRecord(1, {"customer_id": "C001"}),
        BronzeRecord(2, {"customer_id": ""}),
    ]

    repository.get_bronze_batch.side_effect = [records, []]

    monkeypatch.setattr(
        service_module,
        "validate_batch",
        lambda records, schema, uniqueness_results: ValidationBatchResult(
            record_results=[
                RecordValidationResult(
                    record_id=1,
                    outcome="ACCEPTED",
                ),
                RecordValidationResult(
                    record_id=2,
                    outcome="REJECTED",
                ),
            ]
        ),
    )

    summary = service.process(ingestion_id)

    assert summary.records_evaluated == 2
    assert summary.records_accepted == 1
    assert summary.records_rejected == 1
    assert summary.quality_status == "PARTIAL"

    repository.complete_validation_run.assert_called_once()
    repository.fail_validation_run.assert_not_called()


def test_empty_ingestion_completes_successfully(
    service,
    repository,
    ingestion_id,
    configure_service,
):
    repository.get_bronze_batch.return_value = []

    summary = service.process(ingestion_id)

    assert summary == ValidationSummary(
        records_evaluated=0,
        records_accepted=0,
        records_rejected=0,
    )
    assert summary.quality_status == "PASSED"

    repository.persist_validation_results.assert_not_called()
    repository.persist_dataset_issues.assert_called_once()

    dataset_issues = repository.persist_dataset_issues.call_args.kwargs[
        "dataset_issues"
    ]

    assert len(dataset_issues) == 1
    assert dataset_issues[0].rule == "empty_dataset"
    assert dataset_issues[0].severity == "INFO"

    repository.complete_validation_run.assert_called_once()
    repository.fail_validation_run.assert_not_called()


def test_dataset_issues_are_deduplicated(
    service,
    repository,
    ingestion_id,
    configure_service,
    monkeypatch,
):
    records = [
        BronzeRecord(1, {"unexpected": "value"}),
        BronzeRecord(2, {"unexpected": "value"}),
    ]

    issue = BronzeValidationIssue(
        record_id=None,
        column_name="unexpected",
        rule="unexpected_column",
        severity="WARNING",
        message="Unexpected column found.",
        value="unexpected",
    )

    repository.get_bronze_batch.side_effect = [records, []]

    monkeypatch.setattr(
        service_module,
        "validate_batch",
        lambda records, schema, uniqueness_results: ValidationBatchResult(
            record_results=[
                RecordValidationResult(
                    record_id=record.record_id,
                    outcome="ACCEPTED",
                )
                for record in records
            ],
            dataset_issues=[issue],
        ),
    )

    summary = service.process(ingestion_id)

    assert summary.records_evaluated == 2

    repository.persist_dataset_issues.assert_called_once()

    persisted_issues = repository.persist_dataset_issues.call_args.kwargs[
        "dataset_issues"
    ]

    assert len(persisted_issues) == 1
    assert persisted_issues[0].rule == "unexpected_column"


def test_validation_failure_marks_run_as_failed(
    service,
    repository,
    ingestion_id,
    configure_service,
    monkeypatch,
):
    repository.get_bronze_batch.return_value = [
        BronzeRecord(1, {"customer_id": "C001"})
    ]

    monkeypatch.setattr(
        service_module,
        "validate_batch",
        MagicMock(side_effect=RuntimeError("Validation engine failed.")),
    )

    with pytest.raises(
        RuntimeError,
        match="Validation engine failed.",
    ):
        service.process(ingestion_id)

    repository.fail_validation_run.assert_called_once()

    failure_args = repository.fail_validation_run.call_args.kwargs

    assert failure_args["error_message"] == "Validation engine failed."
    assert failure_args["validation_run_id"] == (
        repository.create_validation_run.return_value
    )

    repository.complete_validation_run.assert_not_called()


@pytest.mark.parametrize(
    "schema_version",
    [None, True, False, 0, -1, 1.5, "invalid", ""],
)
def test_invalid_schema_version_is_rejected(
    service,
    repository,
    ingestion_id,
    schema_version,
):
    repository.get_ingestion_metadata.return_value = {
        "status": "succeeded",
        "schema_name": "customers",
        "schema_version": schema_version,
    }

    with pytest.raises((ValueError, TypeError)):
        service.process(ingestion_id)

    repository.create_validation_run.assert_not_called()
    repository.get_bronze_batch.assert_not_called()


@pytest.mark.parametrize(
    ("schema_version", "expected"),
    [
        (1, 1),
        ("1", 1),
        ("02", 2),
    ],
)
def test_valid_schema_version_is_normalized(
    schema_version,
    expected,
):
    assert ValidationService._resolve_expected_version(schema_version) == expected


def test_pagination_must_advance(
    service,
    repository,
    ingestion_id,
    configure_service,
):
    repository.get_bronze_batch.return_value = [
        BronzeRecord(1, {"customer_id": "C001"})
    ]
    repository.get_uniqueness_results.return_value = {}

    with pytest.raises(
        RuntimeError,
        match="Bronze pagination did not advance.",
    ):
        service.process(ingestion_id)

    repository.fail_validation_run.assert_called_once()

    # The first batch is valid and gets persisted.
    # The repeated batch is detected before being persisted again.
    assert repository.persist_validation_results.call_count == 1

    repository.complete_validation_run.assert_not_called()
