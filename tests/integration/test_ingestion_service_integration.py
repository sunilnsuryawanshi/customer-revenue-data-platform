from __future__ import annotations

import csv
import uuid
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from config.config_loader import load_config_bundle
from config.database import engine
from ingestion.ingestion_service import (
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
    """Register real snapshots and clean up their database records afterward."""

    created: list[dict] = []

    def register(records: list[dict[str, str]]) -> dict:
        test_id = uuid.uuid4()

        unique_records = [
            {
                **record,
                "customerID": f"{record['customerID']}-{test_id.hex[:12]}",
            }
            for record in records
        ]

        source_path = tmp_path / f"customers-{test_id.hex}.csv"
        storage = SnapshotStorage(tmp_path / f"snapshots-{test_id.hex}")
        worker_id = f"ingestion-test-{test_id.hex[:12]}"

        write_source_file(source_path, unique_records)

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
            "related_ingestion_ids": [result.ingestion_id],
        }

        created.append(case)
        return case

    yield register

    for case in reversed(created):
        snapshot_id = case["snapshot_id"]

        with engine.begin() as connection:
            # Delete retry attempts before their parent attempts because
            # retry_of_ingestion_id references the parent ingestion.
            for attempt_id in reversed(case["related_ingestion_ids"]):
                connection.execute(
                    text("""
                        DELETE FROM bronze.source_records
                        WHERE ingestion_id = :ingestion_id
                    """),
                    {"ingestion_id": attempt_id},
                )

                connection.execute(
                    text("""
                        DELETE FROM audit.ingestion_snapshot_usage
                        WHERE ingestion_id = :ingestion_id
                    """),
                    {"ingestion_id": attempt_id},
                )

                connection.execute(
                    text("""
                        DELETE FROM audit.ingestion_leases
                        WHERE ingestion_id = :ingestion_id
                    """),
                    {"ingestion_id": attempt_id},
                )

                connection.execute(
                    text("""
                        DELETE FROM audit.ingestion_runs
                        WHERE ingestion_id = :ingestion_id
                    """),
                    {"ingestion_id": attempt_id},
                )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshots
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot_id},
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


def count_bronze_records(ingestion_id: uuid.UUID) -> int:
    with engine.connect() as connection:
        return connection.execute(
            text("""
                SELECT COUNT(*)
                FROM bronze.source_records
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        ).scalar_one()


def test_successful_ingestion_loads_all_records_into_bronze(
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
    assert result.rows_inserted == 3
    assert result.rows_rejected == 0

    assert state["status"] == "succeeded"
    assert state["rows_read"] == 3
    assert state["rows_inserted"] == 3
    assert state["rows_rejected"] == 0

    assert count_bronze_records(case["ingestion_id"]) == 3

    with engine.connect() as connection:
        bronze_records = (
            connection.execute(
                text("""
                    SELECT
                        source_record_number,
                        raw_data
                    FROM bronze.source_records
                    WHERE ingestion_id = :ingestion_id
                    ORDER BY source_record_number
                """),
                {"ingestion_id": case["ingestion_id"]},
            )
            .mappings()
            .all()
        )

    assert [row["source_record_number"] for row in bronze_records] == [
        2,
        3,
        4,
    ]

    assert [
        row["raw_data"]["customerID"].split("-")[0]
        for row in bronze_records
    ] == [
        "SUCCESS",
        "SUCCESS",
        "SUCCESS",
    ]

    assert bronze_records[0]["raw_data"]["gender"] == "Female"
    assert bronze_records[1]["raw_data"]["gender"] == "Female"
    assert bronze_records[2]["raw_data"]["gender"] == "Unknown"


def test_all_invalid_records_are_persisted_in_bronze(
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
    assert result.rows_inserted == 1
    assert result.rows_rejected == 0

    assert state["status"] == "succeeded"
    assert state["rows_read"] == 1
    assert state["rows_inserted"] == 1
    assert state["rows_rejected"] == 0

    assert count_bronze_records(case["ingestion_id"]) == 1


def test_duplicate_customer_ids_across_batches_are_all_persisted_in_bronze(
    ingestion_factory,
):
    duplicate_id = "CROSS-BATCH-DUPLICATE"

    records = [
        make_customer(duplicate_id),
    ]

    records.extend(
        make_customer(f"CROSS-BATCH-{index:04d}")
        for index in range(1, 1000)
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
    assert result.rows_inserted == 1001
    assert result.rows_rejected == 0

    assert state["status"] == "succeeded"
    assert state["rows_read"] == 1001
    assert state["rows_inserted"] == 1001
    assert state["rows_rejected"] == 0

    assert count_bronze_records(case["ingestion_id"]) == 1001

    with engine.connect() as connection:
        duplicate_records = (
            connection.execute(
                text("""
                    SELECT
                        source_record_number,
                        raw_data ->> 'customerID' AS customer_id
                    FROM bronze.source_records
                    WHERE ingestion_id = :ingestion_id
                      AND raw_data ->> 'customerID' LIKE :customer_id
                    ORDER BY source_record_number
                """),
                {
                    "ingestion_id": case["ingestion_id"],
                    "customer_id": f"{duplicate_id}-%",
                },
            )
            .mappings()
            .all()
        )

    assert len(duplicate_records) == 2
    assert [
        row["source_record_number"] for row in duplicate_records
    ] == [2, 1002]


def test_failure_after_first_batch_rolls_back_all_loaded_records(
    ingestion_factory,
    monkeypatch,
):
    records = [
        make_customer(f"ROLLBACK-{index:04d}")
        for index in range(1001)
    ]

    case = ingestion_factory(records)

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    original_renew_lease = service._renew_lease
    calls = 0

    def fail_on_second_batch(*args, **kwargs):
        nonlocal calls
        calls += 1

        if calls == 2:
            raise RuntimeError("Simulated second-batch failure.")

        return original_renew_lease(*args, **kwargs)

    monkeypatch.setattr(
        service,
        "_renew_lease",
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

    # All Bronze inserts must roll back, including the first batch.
    assert count_bronze_records(case["ingestion_id"]) == 0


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

    def fail_during_lease_renewal(*args, **kwargs):
        raise OperationalError(
            "simulated statement",
            {},
            SimulatedSerializationFailure("serialization failure"),
        )

    monkeypatch.setattr(
        service,
        "_renew_lease",
        fail_during_lease_renewal,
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

    # The processing transaction must roll back completely.
    assert count_bronze_records(case["ingestion_id"]) == 0


def test_successful_retry_does_not_duplicate_bronze_records(
    ingestion_factory,
    monkeypatch,
):
    records = [
        make_customer("RETRY-001"),
        make_customer("RETRY-002"),
        make_customer("RETRY-003"),
    ]

    case = ingestion_factory(records)

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    class SimulatedSerializationFailure(Exception):
        pgcode = "40001"

    def fail_during_lease_renewal(*args, **kwargs):
        raise OperationalError(
            "simulated statement",
            {},
            SimulatedSerializationFailure("serialization failure"),
        )

    monkeypatch.setattr(
        service,
        "_renew_lease",
        fail_during_lease_renewal,
    )

    with pytest.raises(OperationalError):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    # The failed attempt must leave no Bronze records.
    assert count_bronze_records(case["ingestion_id"]) == 0

    # Make the scheduled retry immediately eligible.
    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_runs
                SET next_retry_at = completed_at
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": case["ingestion_id"]},
        )

    retry_dispatches = service.retry_manager.create_due_retries(
        worker_id=case["worker_id"],
        config_bundle=load_config_bundle(),
    )

    assert len(retry_dispatches) == 1

    retry = retry_dispatches[0]

    assert retry.status == "running"
    assert retry.retry_of_ingestion_id == case["ingestion_id"]
    assert retry.attempt_number == 2
    assert retry.lease_generation == 1

    # Register the child attempt for fixture cleanup.
    case["related_ingestion_ids"].append(retry.ingestion_id)

    retry_service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    result = retry_service.process(
        ingestion_id=retry.ingestion_id,
        worker_id=retry.worker_id,
        lease_generation=retry.lease_generation,
    )

    assert result.status == "succeeded"
    assert result.rows_read == 3
    assert result.rows_inserted == 3
    assert result.rows_rejected == 0

    # Parent failed attempt has no records; successful retry has exactly 3.
    assert count_bronze_records(case["ingestion_id"]) == 0
    assert count_bronze_records(retry.ingestion_id) == 3

    with engine.connect() as connection:
        positions = connection.execute(
            text("""
                SELECT source_record_number
                FROM bronze.source_records
                WHERE ingestion_id = :ingestion_id
                ORDER BY source_record_number
            """),
            {"ingestion_id": retry.ingestion_id},
        ).scalars().all()

    assert positions == [2, 3, 4]


def test_permanent_processing_failure_is_not_scheduled_for_retry(
    ingestion_factory,
    monkeypatch,
):
    case = ingestion_factory([make_customer("PERMANENT-001")])

    service = IngestionService(
        database_engine=engine,
        storage=case["storage"],
    )

    def fail_with_value_error(*args, **kwargs):
        raise ValueError("Simulated invalid source processing configuration.")

    monkeypatch.setattr(
        service,
        "_renew_lease",
        fail_with_value_error,
    )

    with pytest.raises(
        ValueError,
        match="Simulated invalid source processing configuration",
    ):
        service.process(
            ingestion_id=case["ingestion_id"],
            worker_id=case["worker_id"],
        )

    state = read_ingestion_state(case["ingestion_id"])
    lease = read_lease_state(case["ingestion_id"])

    assert state["status"] == "failed"
    assert state["error_code"] == "source_or_configuration_failure"
    assert state["next_retry_at"] is None
    assert state["attempt_number"] == 1
    assert lease["status"] == "revoked"

    assert count_bronze_records(case["ingestion_id"]) == 0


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
    assert count_bronze_records(case["ingestion_id"]) == 0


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
    assert count_bronze_records(case["ingestion_id"]) == 0