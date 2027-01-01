from __future__ import annotations

import csv
import json
import uuid
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text

from config.database import engine
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_registration import SnapshotRegistrationService
from validation.models import (
    BronzeValidationIssue,
    RecordValidationResult,
    ValidationBatchResult,
    ValidationSummary,
)
from validation.repository import ValidationRepository


@pytest.fixture
def bronze_case(tmp_path: Path):
    """Register an ingestion and provide controlled Bronze record insertion."""

    created: list[dict[str, Any]] = []

    def create_case(records: list[dict[str, Any]]) -> dict[str, Any]:
        test_id = uuid.uuid4()
        source_path = tmp_path / f"validation-{test_id.hex}.csv"
        storage = SnapshotStorage(tmp_path / f"snapshots-{test_id.hex}")
        worker_id = f"validation-test-{test_id.hex[:12]}"

        with source_path.open(
            "w",
            encoding="utf-8",
            newline="",
        ) as file:
            writer = csv.writer(file)
            writer.writerow(["placeholder"])
            writer.writerow([f"validation-test-{test_id.hex}"])

        registration = SnapshotRegistrationService(
            storage=storage,
            database_engine=engine,
        )

        result = registration.register(
            source_path=source_path,
            worker_id=worker_id,
        )

        assert result.status == "available"
        assert result.snapshot_id is not None

        case = {
            "ingestion_id": result.ingestion_id,
            "snapshot_id": result.snapshot_id,
            "storage": storage,
        }
        created.append(case)

        with engine.begin() as connection:
            for index, raw_data in enumerate(records, start=1):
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
                    {
                        "ingestion_id": result.ingestion_id,
                        "source_record_number": index,
                        "raw_data": json.dumps(
                            raw_data,
                            ensure_ascii=False,
                            allow_nan=False,
                        ),
                    },
                )

        return case

    yield create_case

    for case in reversed(created):
        with engine.begin() as connection:
            connection.execute(
                text("""
                    DELETE FROM quality.validation_issues
                    WHERE validation_run_id IN (
                        SELECT validation_run_id
                        FROM quality.validation_runs
                        WHERE ingestion_id = :ingestion_id
                    )
                    OR result_id IN (
                        SELECT result_id
                        FROM quality.record_quality_results
                        WHERE validation_run_id IN (
                            SELECT validation_run_id
                            FROM quality.validation_runs
                            WHERE ingestion_id = :ingestion_id
                        )
                    )
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM quality.record_quality_results
                    WHERE validation_run_id IN (
                        SELECT validation_run_id
                        FROM quality.validation_runs
                        WHERE ingestion_id = :ingestion_id
                    )
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM quality.validation_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM bronze.source_records
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshot_usage
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_leases
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshots
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": case["snapshot_id"]},
            )

        storage = case["storage"]
        storage_path = (
            storage.objects_directory / f"{case['snapshot_id']}.csv"
        )

        if storage_path.exists():
            storage_path.unlink()


# ----------------------------------------------------------------------
# Bronze retrieval
# ----------------------------------------------------------------------


def test_get_bronze_batch_returns_records_in_order(bronze_case):
    case = bronze_case([
        {"customerID": "C001"},
        {"customerID": "C002"},
        {"customerID": "C003"},
    ])

    repository = ValidationRepository(engine)

    records = repository.get_bronze_batch(
        ingestion_id=case["ingestion_id"],
        batch_size=10,
    )

    assert [record.record_id for record in records] == sorted(
        record.record_id for record in records
    )

    assert [record.raw_data["customerID"] for record in records] == [
        "C001",
        "C002",
        "C003",
    ]


def test_get_bronze_batch_uses_keyset_pagination(bronze_case):
    case = bronze_case([
        {"customerID": f"C{index:03d}"}
        for index in range(1, 6)
    ])

    repository = ValidationRepository(engine)

    first_batch = repository.get_bronze_batch(
        case["ingestion_id"],
        batch_size=2,
    )

    second_batch = repository.get_bronze_batch(
        case["ingestion_id"],
        last_record_id=first_batch[-1].record_id,
        batch_size=2,
    )

    third_batch = repository.get_bronze_batch(
        case["ingestion_id"],
        last_record_id=second_batch[-1].record_id,
        batch_size=2,
    )

    all_records = first_batch + second_batch + third_batch

    assert len(first_batch) == 2
    assert len(second_batch) == 2
    assert len(third_batch) == 1
    assert len({record.record_id for record in all_records}) == 5

    assert [record.raw_data["customerID"] for record in all_records] == [
        f"C{index:03d}" for index in range(1, 6)
    ]


def test_get_bronze_batch_returns_empty_list_when_no_records(bronze_case):
    case = bronze_case([])

    repository = ValidationRepository(engine)

    records = repository.get_bronze_batch(case["ingestion_id"])

    assert records == []


@pytest.mark.parametrize(
    ("last_record_id", "batch_size"),
    [
        (-1, 10),
        (0, 0),
        (0, -1),
    ],
)
def test_get_bronze_batch_rejects_invalid_pagination(
    last_record_id,
    batch_size,
):
    repository = ValidationRepository(engine)

    with pytest.raises(ValueError):
        repository.get_bronze_batch(
            ingestion_id=uuid.uuid4(),
            last_record_id=last_record_id,
            batch_size=batch_size,
        )


# ----------------------------------------------------------------------
# Uniqueness detection
# ----------------------------------------------------------------------


def test_uniqueness_detection_finds_both_duplicate_records(bronze_case):
    case = bronze_case([
        {"customerID": "DUPLICATE-001"},
        {"customerID": "UNIQUE-001"},
        {"customerID": "DUPLICATE-001"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            }
        ],
    )

    duplicate_ids = {
        record.record_id
        for record in records
        if record.raw_data["customerID"] == "DUPLICATE-001"
    }

    assert set(results) == duplicate_ids

    assert all(
        "unique_customer_id" in results[record_id]
        for record_id in duplicate_ids
    )


def test_uniqueness_detection_checks_duplicates_across_batches(bronze_case):
    case = bronze_case([
        {"customerID": "CROSS-BATCH-DUPLICATE"},
        *[
            {"customerID": f"UNIQUE-{index:03d}"}
            for index in range(1, 5)
        ],
        {"customerID": "CROSS-BATCH-DUPLICATE"},
    ])

    repository = ValidationRepository(engine)

    first_batch = repository.get_bronze_batch(
        case["ingestion_id"],
        batch_size=2,
    )

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=first_batch,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            }
        ],
    )

    assert first_batch[0].record_id in results


def test_uniqueness_detection_supports_composite_keys(bronze_case):
    case = bronze_case([
        {"customerID": "C001", "country": "IN"},
        {"customerID": "C001", "country": "US"},
        {"customerID": "C001", "country": "IN"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_country",
                "columns": ["customerID", "country"],
            }
        ],
    )

    assert set(results) == {
        records[0].record_id,
        records[2].record_id,
    }


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        " ",
        "\t",
        "\n",
        " \t\n ",
    ],
)
def test_uniqueness_detection_ignores_blank_keys(bronze_case, value):
    case = bronze_case([
        {"customerID": value},
        {"customerID": value},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            }
        ],
    )

    assert results == {}


def test_uniqueness_detection_ignores_missing_keys(bronze_case):
    case = bronze_case([
        {"other_field": "value"},
        {"other_field": "value"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            }
        ],
    )

    assert results == {}


def test_uniqueness_detection_preserves_jsonb_type_distinctions(bronze_case):
    case = bronze_case([
        {"customerID": 1},
        {"customerID": "1"},
        {"customerID": 1},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            }
        ],
    )

    assert set(results) == {
        records[0].record_id,
        records[2].record_id,
    }


def test_uniqueness_detection_isolated_by_ingestion(bronze_case):
    first_case = bronze_case([
        {"customerID": "SAME-ID"},
    ])

    # A second ingestion with the same business key must not affect the first.
    bronze_case([
        {"customerID": "SAME-ID"},
    ])

    repository = ValidationRepository(engine)

    records = repository.get_bronze_batch(first_case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=first_case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            }
        ],
    )

    assert results == {}


def test_record_can_violate_multiple_uniqueness_constraints(bronze_case):
    case = bronze_case([
        {"customerID": "C001", "email": "same@example.com"},
        {"customerID": "C001", "email": "same@example.com"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[
            {
                "name": "unique_customer_id",
                "columns": ["customerID"],
            },
            {
                "name": "unique_email",
                "columns": ["email"],
            },
        ],
    )

    for record in records:
        assert set(results[record.record_id]) == {
            "unique_customer_id",
            "unique_email",
        }


def test_get_uniqueness_results_returns_empty_without_constraints(bronze_case):
    case = bronze_case([
        {"customerID": "C001"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    results = repository.get_uniqueness_results(
        ingestion_id=case["ingestion_id"],
        records=records,
        constraints=[],
    )

    assert results == {}


def test_get_uniqueness_results_rejects_duplicate_record_ids(bronze_case):
    case = bronze_case([
        {"customerID": "C001"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    with pytest.raises(ValueError, match="must be unique"):
        repository.get_uniqueness_results(
            ingestion_id=case["ingestion_id"],
            records=[records[0], records[0]],
            constraints=[
                {
                    "name": "unique_customer_id",
                    "columns": ["customerID"],
                }
            ],
        )


# ----------------------------------------------------------------------
# Validation run helpers
# ----------------------------------------------------------------------


def create_test_validation_run(repository, ingestion_id):
    """Create a validation run for persistence integration tests."""

    return repository.create_validation_run(
        ingestion_id=ingestion_id,
        schema_name="telco_customer",
        schema_version="1",
        ruleset_version="1.0",
        schema_checksum="a" * 64,
    )


def read_validation_run(validation_run_id):
    """Read the persisted validation run state."""

    with engine.connect() as connection:
        return (
            connection.execute(
                text("""
                    SELECT
                        validation_run_id,
                        schema_checksum,
                        execution_status,
                        quality_status,
                        records_evaluated,
                        records_accepted,
                        records_rejected,
                        completed_at,
                        error_message
                    FROM quality.validation_runs
                    WHERE validation_run_id = :validation_run_id
                """),
                {"validation_run_id": validation_run_id},
            )
            .mappings()
            .one()
        )


def count_quality_results(validation_run_id):
    with engine.connect() as connection:
        return connection.execute(
            text("""
                SELECT COUNT(*)
                FROM quality.record_quality_results
                WHERE validation_run_id = :validation_run_id
            """),
            {"validation_run_id": validation_run_id},
        ).scalar_one()


def count_validation_issues(validation_run_id):
    with engine.connect() as connection:
        return connection.execute(
            text("""
                SELECT COUNT(*)
                FROM quality.validation_issues AS issue
                LEFT JOIN quality.record_quality_results AS result
                    ON result.result_id = issue.result_id
                WHERE result.validation_run_id = :validation_run_id
                   OR issue.validation_run_id = :validation_run_id
            """),
            {"validation_run_id": validation_run_id},
        ).scalar_one()


# ----------------------------------------------------------------------
# Validation run creation and persistence
# ----------------------------------------------------------------------


def test_create_validation_run_persists_running_state(bronze_case):
    case = bronze_case([])
    repository = ValidationRepository(engine)

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    state = read_validation_run(validation_run_id)

    assert state["execution_status"] == "RUNNING"
    assert state["quality_status"] == "PENDING"
    assert state["schema_checksum"] == "a" * 64
    assert state["records_evaluated"] == 0
    assert state["records_accepted"] == 0
    assert state["records_rejected"] == 0
    assert state["completed_at"] is None


def test_persist_validation_results_inserts_record_outcomes(bronze_case):
    case = bronze_case([
        {"customerID": "C001"},
        {"customerID": "C002"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    batch_result = ValidationBatchResult(
        record_results=[
            RecordValidationResult(
                record_id=records[0].record_id,
                outcome="ACCEPTED",
            ),
            RecordValidationResult(
                record_id=records[1].record_id,
                outcome="REJECTED",
            ),
        ]
    )

    with engine.begin() as connection:
        repository.persist_validation_results(
            connection,
            validation_run_id,
            batch_result,
        )

    assert count_quality_results(validation_run_id) == 2

    with engine.connect() as connection:
        outcomes = connection.execute(
            text("""
                SELECT outcome
                FROM quality.record_quality_results
                WHERE validation_run_id = :validation_run_id
                ORDER BY record_id
            """),
            {"validation_run_id": validation_run_id},
        ).scalars().all()

    assert outcomes == ["ACCEPTED", "REJECTED"]


def test_persist_validation_results_links_record_issues_correctly(
    bronze_case,
):
    case = bronze_case([
        {"customerID": ""},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    batch_result = ValidationBatchResult(
        record_results=[
            RecordValidationResult(
                record_id=records[0].record_id,
                outcome="REJECTED",
                issues=(
                    BronzeValidationIssue(
                        record_id=records[0].record_id,
                        column_name="customerID",
                        rule="required",
                        severity="ERROR",
                        message="Customer ID is required.",
                        value="",
                    ),
                ),
            ),
        ]
    )

    with engine.begin() as connection:
        repository.persist_validation_results(
            connection,
            validation_run_id,
            batch_result,
        )

    with engine.connect() as connection:
        issue = (
            connection.execute(
                text("""
                    SELECT
                        issue.result_id,
                        issue.validation_run_id,
                        issue.column_name,
                        issue.rule,
                        issue.severity,
                        issue.message,
                        issue.observed_value
                    FROM quality.validation_issues AS issue
                    JOIN quality.record_quality_results AS result
                        ON result.result_id = issue.result_id
                    WHERE result.validation_run_id = :validation_run_id
                """),
                {"validation_run_id": validation_run_id},
            )
            .mappings()
            .one()
        )

    assert issue["result_id"] is not None
    assert issue["validation_run_id"] is None
    assert issue["column_name"] == "customerID"
    assert issue["rule"] == "required"
    assert issue["severity"] == "ERROR"
    assert issue["message"] == "Customer ID is required."
    assert issue["observed_value"] == ""


def test_persist_dataset_issues_links_issues_to_validation_run(bronze_case):
    case = bronze_case([])
    repository = ValidationRepository(engine)

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    dataset_issues = [
        BronzeValidationIssue(
            record_id=None,
            column_name=None,
            rule="unexpected_columns",
            severity="WARNING",
            message="Unexpected columns were detected.",
            value=["extra_column"],
        ),
    ]

    with engine.begin() as connection:
        repository.persist_dataset_issues(
            connection,
            validation_run_id,
            dataset_issues,
        )

    with engine.connect() as connection:
        issue = (
            connection.execute(
                text("""
                    SELECT
                        validation_run_id,
                        result_id,
                        column_name,
                        rule,
                        severity,
                        observed_value
                    FROM quality.validation_issues
                    WHERE validation_run_id = :validation_run_id
                      AND result_id IS NULL
                      AND rule = 'unexpected_columns'
                """),
                {"validation_run_id": validation_run_id},
            )
            .mappings()
            .one()
        )

    assert issue["validation_run_id"] == validation_run_id
    assert issue["result_id"] is None
    assert issue["column_name"] is None
    assert issue["severity"] == "WARNING"
    assert issue["observed_value"] == ["extra_column"]
    assert count_validation_issues(validation_run_id) == 1


# ----------------------------------------------------------------------
# Validation run completion and failure
# ----------------------------------------------------------------------


def test_complete_validation_run_updates_final_counts(bronze_case):
    case = bronze_case([
        {"customerID": "C001"},
        {"customerID": "C002"},
        {"customerID": "C003"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    batch_result = ValidationBatchResult(
        record_results=[
            RecordValidationResult(
                record_id=records[0].record_id,
                outcome="ACCEPTED",
            ),
            RecordValidationResult(
                record_id=records[1].record_id,
                outcome="ACCEPTED",
            ),
            RecordValidationResult(
                record_id=records[2].record_id,
                outcome="REJECTED",
            ),
        ]
    )

    summary = ValidationSummary(
        records_evaluated=3,
        records_accepted=2,
        records_rejected=1,
    )

    with engine.begin() as connection:
        repository.persist_validation_results(
            connection,
            validation_run_id,
            batch_result,
        )

        repository.complete_validation_run(
            connection,
            validation_run_id,
            summary,
        )

    state = read_validation_run(validation_run_id)

    assert state["execution_status"] == "COMPLETED"
    assert state["quality_status"] == "PARTIAL"
    assert state["records_evaluated"] == 3
    assert state["records_accepted"] == 2
    assert state["records_rejected"] == 1
    assert state["completed_at"] is not None
    assert state["error_message"] is None


def test_failed_persistence_transaction_rolls_back_results(bronze_case):
    case = bronze_case([
        {"customerID": "C001"},
    ])

    repository = ValidationRepository(engine)
    records = repository.get_bronze_batch(case["ingestion_id"])

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    batch_result = ValidationBatchResult(
        record_results=[
            RecordValidationResult(
                record_id=records[0].record_id,
                outcome="ACCEPTED",
            ),
        ]
    )

    with (
        pytest.raises(
            RuntimeError,
            match="Simulated persistence failure",
        ),
        engine.begin() as connection,
    ):
        repository.persist_validation_results(
            connection,
            validation_run_id,
            batch_result,
        )

        raise RuntimeError("Simulated persistence failure.")

    assert count_quality_results(validation_run_id) == 0

    state = read_validation_run(validation_run_id)

    assert state["execution_status"] == "RUNNING"
    assert state["quality_status"] == "PENDING"


def test_fail_validation_run_records_execution_failure(bronze_case):
    case = bronze_case([])
    repository = ValidationRepository(engine)

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    repository.fail_validation_run(
        validation_run_id,
        "Simulated validation execution failure.",
    )

    state = read_validation_run(validation_run_id)

    assert state["execution_status"] == "FAILED"
    assert state["quality_status"] == "PENDING"
    assert state["completed_at"] is not None
    assert state["error_message"] == (
        "Simulated validation execution failure."
    )

    assert count_quality_results(validation_run_id) == 0


def test_complete_validation_run_rejects_inconsistent_counts(bronze_case):
    case = bronze_case([])
    repository = ValidationRepository(engine)

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    summary = ValidationSummary(
        records_evaluated=5,
        records_accepted=3,
        records_rejected=1,
    )

    with (
        engine.begin() as connection,
        pytest.raises(ValueError, match="must equal"),
    ):
        repository.complete_validation_run(
            connection,
            validation_run_id,
            summary,
        )

    state = read_validation_run(validation_run_id)

    assert state["execution_status"] == "RUNNING"
    assert state["quality_status"] == "PENDING"


def test_completed_validation_run_cannot_be_completed_again(bronze_case):
    case = bronze_case([])
    repository = ValidationRepository(engine)

    validation_run_id = create_test_validation_run(
        repository,
        case["ingestion_id"],
    )

    summary = ValidationSummary(
        records_evaluated=0,
        records_accepted=0,
        records_rejected=0,
    )

    with engine.begin() as connection:
        repository.complete_validation_run(
            connection,
            validation_run_id,
            summary,
        )

    with (
        engine.begin() as connection,
        pytest.raises(ValueError, match="not RUNNING"),
    ):
        repository.complete_validation_run(
            connection,
            validation_run_id,
            summary,
        )