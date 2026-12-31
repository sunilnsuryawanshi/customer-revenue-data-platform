from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from config.config_loader import load_config_bundle
from config.database import engine
from ingestion.retry_manager import RetryManager
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_registration import SnapshotRegistrationService


@pytest.fixture
def registered_ingestion(tmp_path: Path):
    """Register real snapshots and clean up all related database records."""

    correlation_ids: list[UUID] = []
    snapshot_ids: list[UUID] = []

    def register():
        source_id = uuid4().hex
        worker_id = f"retry-test-worker-{source_id[:12]}"

        source_path = tmp_path / f"source-{source_id}.csv"
        source_path.write_text(
            f"customerID,value\nCUSTOMER-{source_id},test\n",
            encoding="utf-8",
        )

        storage = SnapshotStorage(tmp_path / f"snapshots-{source_id}")

        registration = SnapshotRegistrationService(
            storage,
            database_engine=engine,
        ).register(
            source_path=source_path,
            worker_id=worker_id,
        )

        assert registration.status == "available"

        ingestion_id = UUID(str(registration.ingestion_id))
        snapshot_id = UUID(str(registration.snapshot_id))

        with engine.connect() as connection:
            correlation_id = connection.execute(
                text("""
                    SELECT correlation_id
                    FROM audit.ingestion_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": ingestion_id},
            ).scalar_one()

        correlation_ids.append(correlation_id)
        snapshot_ids.append(snapshot_id)

        return registration, worker_id, storage

    yield register

    if correlation_ids:
        with engine.begin() as connection:
            related_ingestion_ids = (
                connection.execute(
                    text("""
                    SELECT ingestion_id
                    FROM audit.ingestion_runs
                    WHERE correlation_id = ANY(:correlation_ids)
                """),
                    {"correlation_ids": correlation_ids},
                )
                .scalars()
                .all()
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshot_usage
                    WHERE ingestion_id = ANY(:ingestion_ids)
                """),
                {"ingestion_ids": related_ingestion_ids},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_leases
                    WHERE ingestion_id = ANY(:ingestion_ids)
                """),
                {"ingestion_ids": related_ingestion_ids},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_runs
                    WHERE ingestion_id = ANY(:ingestion_ids)
                """),
                {"ingestion_ids": related_ingestion_ids},
            )

            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_snapshots
                    WHERE snapshot_id = ANY(:snapshot_ids)
                """),
                {"snapshot_ids": snapshot_ids},
            )


@pytest.fixture
def config_bundle():
    return load_config_bundle()


@pytest.fixture
def retry_manager():
    return RetryManager(
        database_engine=engine,
        lease_duration_seconds=300,
        jitter_ratio=0,
    )


def read_ingestion(ingestion_id: UUID) -> dict:
    with engine.connect() as connection:
        result = (
            connection.execute(
                text("""
                SELECT
                    ingestion_id,
                    status,
                    correlation_id,
                    retry_of_ingestion_id,
                    attempt_number,
                    worker_id,
                    rows_read,
                    rows_inserted,
                    rows_rejected,
                    error_code,
                    next_retry_at,
                    completed_at
                FROM audit.ingestion_runs
                WHERE ingestion_id = :ingestion_id
            """),
                {"ingestion_id": ingestion_id},
            )
            .mappings()
            .one()
        )

        return dict(result)


def mark_attempt_due_for_retry(ingestion_id: UUID) -> None:
    """Prepare a failed attempt whose retry schedule is already due."""

    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_runs
                SET
                    status = 'failed',
                    completed_at = started_at,
                    last_activity_at = GREATEST(
                        last_activity_at,
                        started_at
                    ),
                    rows_read = 10,
                    rows_inserted = 0,
                    rows_rejected = 0,
                    error_code = 'transient_database_failure',
                    error_message = 'Test transient failure',
                    next_retry_at = started_at
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        )

        connection.execute(
            text("""
                UPDATE audit.ingestion_leases
                SET status = 'revoked'
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        )


def test_transient_failure_records_retry_schedule(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, worker_id, _ = registered_ingestion()
    ingestion_id = UUID(str(registration.ingestion_id))

    error = OperationalError(
        "SELECT 1",
        {},
        Exception("Temporary database connection failure"),
    )

    recorded = retry_manager.record_failure(
        ingestion_id=ingestion_id,
        worker_id=worker_id,
        lease_generation=1,
        rows_read=17,
        exc=error,
        config_bundle=config_bundle,
    )

    assert recorded is True

    attempt = read_ingestion(ingestion_id)

    assert attempt["status"] == "failed"
    assert attempt["rows_read"] == 17
    assert attempt["rows_inserted"] == 0
    assert attempt["rows_rejected"] == 0
    assert attempt["error_code"] == ("transient_database_or_connection_failure")
    assert attempt["next_retry_at"] is not None
    assert attempt["next_retry_at"] > attempt["completed_at"]

    with engine.connect() as connection:
        lease_status = connection.execute(
            text("""
                SELECT status
                FROM audit.ingestion_leases
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        ).scalar_one()

    assert lease_status == "revoked"


def test_permanent_failure_does_not_schedule_retry(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, worker_id, _ = registered_ingestion()
    ingestion_id = UUID(str(registration.ingestion_id))

    recorded = retry_manager.record_failure(
        ingestion_id=ingestion_id,
        worker_id=worker_id,
        lease_generation=1,
        rows_read=8,
        exc=ValueError("Invalid source configuration"),
        config_bundle=config_bundle,
    )

    assert recorded is True

    attempt = read_ingestion(ingestion_id)

    assert attempt["status"] == "failed"
    assert attempt["rows_read"] == 8
    assert attempt["error_code"] == "source_or_configuration_failure"
    assert attempt["next_retry_at"] is None


def test_expired_lease_cannot_record_failure(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, worker_id, _ = registered_ingestion()
    ingestion_id = UUID(str(registration.ingestion_id))

    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_leases
                SET
                    acquired_at = statement_timestamp()
                        - INTERVAL '2 minutes',
                    last_activity_at = statement_timestamp()
                        - INTERVAL '2 minutes',
                    lease_expires_at = statement_timestamp()
                        - INTERVAL '1 minute'
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        )

    recorded = retry_manager.record_failure(
        ingestion_id=ingestion_id,
        worker_id=worker_id,
        lease_generation=1,
        rows_read=5,
        exc=TimeoutError("Test timeout"),
        config_bundle=config_bundle,
    )

    assert recorded is False

    attempt = read_ingestion(ingestion_id)

    assert attempt["status"] == "running"
    assert attempt["next_retry_at"] is None

def test_retry_chain_preserves_parent_snapshot_and_limit(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, original_worker, _ = registered_ingestion()

    original_id = UUID(str(registration.ingestion_id))
    original = read_ingestion(original_id)

    with engine.connect() as connection:
        original_snapshot_id = connection.execute(
            text("""
                SELECT snapshot_id
                FROM audit.ingestion_snapshot_usage
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": original_id},
        ).scalar_one()

    attempts = [
        {
            "ingestion_id": original_id,
            "worker_id": original_worker,
            "lease_generation": 1,
            "attempt_number": 1,
        }
    ]

    for expected_attempt_number in range(1, 5):
        current = attempts[-1]

        recorded = retry_manager.record_failure(
            ingestion_id=current["ingestion_id"],
            worker_id=current["worker_id"],
            lease_generation=current["lease_generation"],
            rows_read=10,
            exc=TimeoutError("Simulated transient failure"),
            config_bundle=config_bundle,
        )

        assert recorded is True

        failed_attempt = read_ingestion(current["ingestion_id"])

        assert failed_attempt["status"] == "failed"

        if expected_attempt_number == 4:
            assert failed_attempt["next_retry_at"] is None
            break

        assert failed_attempt["next_retry_at"] is not None

        mark_attempt_due_for_retry(current["ingestion_id"])

        dispatches = retry_manager.create_due_retries(
            worker_id=f"retry-chain-worker-{expected_attempt_number}",
            config_bundle=config_bundle,
        )

        assert len(dispatches) == 1

        dispatch = dispatches[0]

        assert dispatch.retry_of_ingestion_id == current["ingestion_id"]
        assert dispatch.attempt_number == expected_attempt_number + 1
        assert dispatch.correlation_id == original["correlation_id"]
        assert dispatch.snapshot_id == original_snapshot_id
        assert dispatch.status == "running"

        attempts.append(
            {
                "ingestion_id": dispatch.ingestion_id,
                "worker_id": dispatch.worker_id,
                "lease_generation": dispatch.lease_generation,
                "attempt_number": dispatch.attempt_number,
            }
        )

    assert len(attempts) == 4

    with engine.connect() as connection:
        rows = (
            connection.execute(
                text("""
                    SELECT
                        r.ingestion_id,
                        r.retry_of_ingestion_id,
                        r.correlation_id,
                        r.attempt_number,
                        u.snapshot_id
                    FROM audit.ingestion_runs AS r
                    JOIN audit.ingestion_snapshot_usage AS u
                      ON u.ingestion_id = r.ingestion_id
                    WHERE r.correlation_id = :correlation_id
                    ORDER BY r.attempt_number
                """),
                {"correlation_id": original["correlation_id"]},
            )
            .mappings()
            .all()
        )

    assert len(rows) == 4

    for index, row in enumerate(rows):
        assert row["attempt_number"] == index + 1
        assert row["snapshot_id"] == original_snapshot_id

        if index == 0:
            assert row["retry_of_ingestion_id"] is None
        else:
            assert row["retry_of_ingestion_id"] == rows[index - 1][
                "ingestion_id"
            ]

    fifth_attempt_dispatches = retry_manager.create_due_retries(
        worker_id="retry-limit-verification-worker",
        config_bundle=config_bundle,
    )

    assert fifth_attempt_dispatches == []

    
def test_due_retry_creates_new_attempt_with_same_snapshot(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, _, _ = registered_ingestion()

    original_id = UUID(str(registration.ingestion_id))
    original = read_ingestion(original_id)

    with engine.connect() as connection:
        original_snapshot_id = connection.execute(
            text("""
                SELECT snapshot_id
                FROM audit.ingestion_snapshot_usage
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": original_id},
        ).scalar_one()

    mark_attempt_due_for_retry(original_id)

    dispatches = retry_manager.create_due_retries(
        worker_id="retry-dispatch-worker",
        config_bundle=config_bundle,
        batch_size=10,
    )

    assert len(dispatches) == 1

    dispatch = dispatches[0]

    assert dispatch.status == "running"
    assert dispatch.retry_of_ingestion_id == original_id
    assert dispatch.correlation_id == original["correlation_id"]
    assert dispatch.attempt_number == 2
    assert dispatch.worker_id == "retry-dispatch-worker"
    assert dispatch.lease_generation == 1
    assert dispatch.snapshot_id == original_snapshot_id

    retry_attempt = read_ingestion(dispatch.ingestion_id)

    assert retry_attempt["status"] == "running"
    assert retry_attempt["retry_of_ingestion_id"] == original_id
    assert retry_attempt["correlation_id"] == original["correlation_id"]
    assert retry_attempt["attempt_number"] == 2

    with engine.connect() as connection:
        retry_snapshot_id = connection.execute(
            text("""
                SELECT snapshot_id
                FROM audit.ingestion_snapshot_usage
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": dispatch.ingestion_id},
        ).scalar_one()

        lease = (
            connection.execute(
                text("""
                SELECT
                    worker_id,
                    lease_generation,
                    status,
                    lease_expires_at > clock_timestamp() AS lease_valid
                FROM audit.ingestion_leases
                WHERE ingestion_id = :ingestion_id
            """),
                {"ingestion_id": dispatch.ingestion_id},
            )
            .mappings()
            .one()
        )

    assert retry_snapshot_id == original_snapshot_id
    assert lease["worker_id"] == "retry-dispatch-worker"
    assert lease["lease_generation"] == 1
    assert lease["status"] == "active"
    assert lease["lease_valid"] is True

    original_after_retry = read_ingestion(original_id)
    assert original_after_retry["next_retry_at"] is None


def test_due_retry_cannot_be_dispatched_twice(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, _, _ = registered_ingestion()
    original_id = UUID(str(registration.ingestion_id))

    mark_attempt_due_for_retry(original_id)

    first_dispatches = retry_manager.create_due_retries(
        worker_id="retry-dispatch-worker",
        config_bundle=config_bundle,
    )

    second_dispatches = retry_manager.create_due_retries(
        worker_id="retry-dispatch-worker",
        config_bundle=config_bundle,
    )

    assert len(first_dispatches) == 1
    assert second_dispatches == []

    with engine.connect() as connection:
        child_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM audit.ingestion_runs
                WHERE retry_of_ingestion_id = :parent_id
            """),
            {"parent_id": original_id},
        ).scalar_one()

    assert child_count == 1


def test_worker_mismatch_cannot_record_failure(
    registered_ingestion,
    config_bundle,
    retry_manager,
):
    registration, worker_id, _ = registered_ingestion()
    ingestion_id = UUID(str(registration.ingestion_id))

    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_runs
                SET worker_id = 'different-worker'
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        )

    recorded = retry_manager.record_failure(
        ingestion_id=ingestion_id,
        worker_id=worker_id,
        lease_generation=1,
        rows_read=5,
        exc=TimeoutError("Test timeout"),
        config_bundle=config_bundle,
    )

    assert recorded is False

    attempt = read_ingestion(ingestion_id)
    assert attempt["status"] == "running"

    with engine.connect() as connection:
        lease_status = connection.execute(
            text("""
                SELECT status
                FROM audit.ingestion_leases
                WHERE ingestion_id = :ingestion_id
            """),
            {"ingestion_id": ingestion_id},
        ).scalar_one()

    assert lease_status == "active"


def test_postgresql_sqlstate_failure_classification(retry_manager):
    class PostgresError(Exception):
        def __init__(self, sqlstate):
            self.sqlstate = sqlstate

    transient_error = OperationalError(
        "SELECT 1",
        {},
        PostgresError("40001"),
    )

    permanent_error = OperationalError(
        "SELECT 1",
        {},
        PostgresError("28P01"),
    )

    assert retry_manager._classify_failure(transient_error) == (
        "transient_database_failure",
        True,
    )

    assert retry_manager._classify_failure(permanent_error) == (
        "database_failure",
        False,
    )
