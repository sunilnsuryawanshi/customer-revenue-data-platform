from __future__ import annotations

import csv
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from config.database import engine
from ingestion.ingestion_service import (
    DataQualityError,
    IngestionService,
    LeaseLostError,
)
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_registration import SnapshotRegistrationService


def make_customer(
    customer_id: str,
    *,
    gender: str = "Female",
) -> dict[str, str]:
    """Build a valid Telco customer record."""

    return {
        "customerID": customer_id,
        "gender": gender,
        "SeniorCitizen": "0",
        "Partner": "Yes",
        "Dependents": "No",
        "tenure": "12",
        "PhoneService": "Yes",
        "MultipleLines": "No",
        "InternetService": "DSL",
        "OnlineSecurity": "No",
        "OnlineBackup": "Yes",
        "DeviceProtection": "No",
        "TechSupport": "No",
        "StreamingTV": "No",
        "StreamingMovies": "Yes",
        "Contract": "Month-to-month",
        "PaperlessBilling": "Yes",
        "PaymentMethod": "Electronic check",
        "MonthlyCharges": "70.35",
        "TotalCharges": "844.20",
        "Churn": "No",
    }


def write_source_file(
    path: Path,
    records: list[dict[str, str]],
) -> Path:
    """Write a CSV source using the complete configured schema."""

    fieldnames = list(make_customer("TEMPLATE").keys())

    with path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)

    return path


@pytest.fixture
def ingestion_factory(tmp_path: Path):
    """
    Register real snapshots and clean up their database records afterward.
    """

    created: list[dict] = []

    def register(records: list[dict[str, str]]) -> dict:
        test_id = uuid.uuid4()
        source_path = tmp_path / f"customers-{test_id.hex}.csv"
        storage = SnapshotStorage(tmp_path / f"snapshots-{test_id.hex}")
        worker_id = f"ingestion-test-{test_id.hex[:12]}"

        write_source_file(source_path, records)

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
            "worker_id": worker_id,
            "source_path": source_path,
        }

        created.append(case)
        return case

    yield register

    for case in reversed(created):
        ingestion_id = case["ingestion_id"]
        snapshot_id = case["snapshot_id"]

        with engine.begin() as connection:
            connection.execute(
                text("""
                    DELETE FROM raw.customers
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.quarantined_records
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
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
                {"snapshot_id": snapshot_id},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )

        storage = case["storage"]
        storage_path = storage.objects_directory / f"{snapshot_id}.csv"

        if storage_path.exists():
            storage_path.unlink()


def read_ingestion_state(ingestion_id: uuid.UUID):
    with engine.connect() as connection:
        return (
            connection.execute(
                text("""
                    SELECT
                        status,
                        rows_read,
                        rows_inserted,
                        rows_rejected,
                        error_code,
                        error_message,
                        next_retry_at,
                        attempt_number
                    FROM audit.ingestion_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )
            .mappings()
            .one()
        )


def read_lease_state(ingestion_id: uuid.UUID):
    with engine.connect() as connection:
        return (
            connection.execute(
                text("""
                    SELECT
                        worker_id,
                        lease_generation,
                        status
                    FROM audit.ingestion_leases
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            )
            .mappings()
            .one()
        )


def count_raw_records(ingestion_id: uuid.UUID) -> int:
    with engine.connect() as connection:
        return connection.execute(
            text("""
                SELECT COUNT(*)
                FROM raw.customers
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        ).scalar_one()


def count_quarantined_records(ingestion_id: uuid.UUID) -> int:
    with engine.connect() as connection:
        return connection.execute(
            text("""
                SELECT COUNT(*)
                FROM audit.quarantined_records
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        ).scalar_one()


def test_successful_ingestion_loads_raw_and_quarantines_invalid_records(
    ingestion_factory,
):
    records = [
        make_customer("SUCCESS-001"),
        make_customer("SUCCESS-002"),
        make_customer("SUCCESS-003", gender="Unknown"),
    ]

    case = ingestion_factory(records)

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    result = service.process(
        ingestion_id=case["ingestion_id"],
        worker_id=case["worker_id"],
    )

    state = read_ingestion_state(case["ingestion_id"])

    assert result.status == "succeeded"
    assert result.rows_read == 3
    assert result.rows_inserted == 2
    assert result.rows_rejected == 1

    assert state["status"] == "succeeded"
    assert state["rows_read"] == 3
    assert state["rows_inserted"] == 2
    assert state["rows_rejected"] == 1

    assert count_raw_records(case["ingestion_id"]) == 2
    assert count_quarantined_records(case["ingestion_id"]) == 1

    with engine.connect() as connection:
        quarantined = (
            connection.execute(
                text("""
                    SELECT
                        source_row_number,
                        raw_record,
                        validation_issues,
                        source_location
                    FROM audit.quarantined_records
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )
            .mappings()
            .one()
        )

    assert quarantined["source_row_number"] == 4
    assert quarantined["raw_record"]["customerID"] == "SUCCESS-003"
    assert quarantined["validation_issues"]
    assert isinstance(quarantined["source_location"], dict)


def test_all_rejected_records_can_complete_successfully(
    ingestion_factory,
):
    records = [
        make_customer("REJECTED-001", gender="Invalid"),
    ]

    case = ingestion_factory(records)

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    result = service.process(
        ingestion_id=case["ingestion_id"],
        worker_id=case["worker_id"],
    )

    state = read_ingestion_state(case["ingestion_id"])

    assert result.status == "succeeded"
    assert result.rows_read == 1
    assert result.rows_inserted == 0
    assert result.rows_rejected == 1

    assert state["status"] == "succeeded"
    assert count_raw_records(case["ingestion_id"]) == 0
    assert count_quarantined_records(case["ingestion_id"]) == 1


def test_duplicate_customer_ids_across_batches_are_all_quarantined(
    ingestion_factory,
):
    duplicate_id = "CROSS-BATCH-DUPLICATE"

    records = [
        make_customer(duplicate_id),
    ]

    records.extend(
        make_customer(f"CROSS-BATCH-{index:04d}") for index in range(1, 1000)
    )

    records.append(make_customer(duplicate_id))

    assert len(records) == 1001

    case = ingestion_factory(records)

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    result = service.process(
        ingestion_id=case["ingestion_id"],
        worker_id=case["worker_id"],
    )

    state = read_ingestion_state(case["ingestion_id"])

    assert result.status == "succeeded"
    assert result.rows_read == 1001
    assert result.rows_inserted == 999
    assert result.rows_rejected == 2

    assert state["status"] == "succeeded"
    assert count_raw_records(case["ingestion_id"]) == 999
    assert count_quarantined_records(case["ingestion_id"]) == 2

    with engine.connect() as connection:
        duplicate_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM audit.quarantined_records
                WHERE ingestion_id = :ingestion_id
                  AND raw_record ->> 'customerID' = :customer_id
            """),
            {
                "ingestion_id": case["ingestion_id"],
                "customer_id": duplicate_id,
            },
        ).scalar_one()

        raw_duplicate_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM raw.customers
                WHERE ingestion_id = :ingestion_id
                  AND "customerID" = :customer_id
            """),
            {
                "ingestion_id": case["ingestion_id"],
                "customer_id": duplicate_id,
            },
        ).scalar_one()

    assert duplicate_count == 2
    assert raw_duplicate_count == 0


def test_failure_after_first_batch_rolls_back_all_loaded_records(
    ingestion_factory,
    monkeypatch,
):
    records = [make_customer(f"ROLLBACK-{index:04d}") for index in range(1001)]

    case = ingestion_factory(records)

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    original_prepare_batch = service._prepare_batch
    calls = 0

    def fail_on_second_batch(*args, **kwargs):
        nonlocal calls
        calls += 1

        if calls == 2:
            raise RuntimeError("Simulated second-batch failure.")

        return original_prepare_batch(*args, **kwargs)

    monkeypatch.setattr(
        service,
        "_prepare_batch",
        fail_on_second_batch,
    )

    with pytest.raises(
        RuntimeError,
        match="Simulated second-batch failure",
    ):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    state = read_ingestion_state(case["ingestion_id"])

    assert calls == 2
    assert state["status"] == "failed"
    assert state["rows_inserted"] == 0

    # The first batch must also have rolled back.
    assert count_raw_records(case["ingestion_id"]) == 0
    assert count_quarantined_records(case["ingestion_id"]) == 0


def test_transient_processing_failure_is_scheduled_by_retry_manager(
    ingestion_factory,
    monkeypatch,
):
    case = ingestion_factory([make_customer("TRANSIENT-001")])

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    class SimulatedSerializationFailure(Exception):
        pgcode = "40001"

    def fail_during_batch_preparation(*args, **kwargs):
        raise OperationalError(
            "simulated statement",
            {},
            SimulatedSerializationFailure("serialization failure"),
        )

    monkeypatch.setattr(
        service,
        "_prepare_batch",
        fail_during_batch_preparation,
    )

    with pytest.raises(OperationalError):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    state = read_ingestion_state(case["ingestion_id"])
    lease = read_lease_state(case["ingestion_id"])

    assert state["status"] == "failed"
    assert state["error_code"] == "transient_database_failure"
    assert state["next_retry_at"] is not None
    assert state["attempt_number"] == 1
    assert lease["status"] == "revoked"

    # The processing transaction must have rolled back completely.
    assert count_raw_records(case["ingestion_id"]) == 0
    assert count_quarantined_records(case["ingestion_id"]) == 0


def test_permanent_data_quality_failure_is_not_scheduled_for_retry(
    ingestion_factory,
    monkeypatch,
):
    case = ingestion_factory([make_customer("PERMANENT-001")])

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    def fail_with_data_quality_error(*args, **kwargs):
        raise DataQualityError("Simulated non-retryable data-quality failure.")

    monkeypatch.setattr(
        service,
        "_prepare_batch",
        fail_with_data_quality_error,
    )

    with pytest.raises(
        DataQualityError,
        match="Simulated non-retryable data-quality failure",
    ):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    state = read_ingestion_state(case["ingestion_id"])
    lease = read_lease_state(case["ingestion_id"])

    assert state["status"] == "failed"
    assert state["error_code"] == "permanent_processing_failure"
    assert state["next_retry_at"] is None
    assert state["attempt_number"] == 1
    assert lease["status"] == "revoked"

    assert count_raw_records(case["ingestion_id"]) == 0
    assert count_quarantined_records(case["ingestion_id"]) == 0


def test_lost_lease_does_not_delegate_failure_recording(
    ingestion_factory,
    monkeypatch,
):
    case = ingestion_factory([make_customer("LOST-LEASE-001")])

    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_leases
                SET status = 'revoked'
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": case["ingestion_id"]},
        )

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    def fail_if_called(**kwargs):
        pytest.fail("A worker without a valid lease must not record failure.")

    monkeypatch.setattr(
        service.retry_manager,
        "record_failure",
        fail_if_called,
    )

    with pytest.raises(LeaseLostError):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    state = read_ingestion_state(case["ingestion_id"])

    assert state["status"] == "running"
    assert state["next_retry_at"] is None
    assert count_raw_records(case["ingestion_id"]) == 0
    assert count_quarantined_records(case["ingestion_id"]) == 0


def test_worker_with_revoked_lease_cannot_process_ingestion(
    ingestion_factory,
):
    records = [
        make_customer("STALE-WORKER-001"),
    ]

    case = ingestion_factory(records)

    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_leases
                SET status = 'revoked'
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": case["ingestion_id"]},
        )

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    with pytest.raises(LeaseLostError):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    state = read_ingestion_state(case["ingestion_id"])

    # A stale worker must not mark the ingestion failed or succeeded.
    assert state["status"] == "running"
    assert count_raw_records(case["ingestion_id"]) == 0
    assert count_quarantined_records(case["ingestion_id"]) == 0
