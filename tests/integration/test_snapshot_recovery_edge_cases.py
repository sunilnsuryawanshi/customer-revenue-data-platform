from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError

from config.config_loader import load_config_bundle
from config.database import engine
from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_recovery import SnapshotRecoveryService


@pytest.fixture
def snapshot_factory():
    """Create isolated registration_pending snapshots in PostgreSQL."""
    created = []

    def create(tmp_path: Path, *, expired_lease: bool = False):
        bundle = load_config_bundle()
        ingestion_id = uuid.uuid4()
        setup_worker = f"setup-{uuid.uuid4().hex[:12]}"
        source = tmp_path / f"source-{uuid.uuid4().hex}.csv"
        source.write_text(
            f"customerID,tenure\nEDGE-{uuid.uuid4().hex},17\n",
            encoding="utf-8",
        )
        storage = SnapshotStorage(tmp_path / f"snapshots-{uuid.uuid4().hex}")
        snapshot = storage.prepare(
            source_path=source,
            source_name=bundle.source.data.name,
            ingestion_id=ingestion_id,
        )

        with engine.begin() as connection:
            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_runs (
                        ingestion_id, source_name, source_file_name,
                        file_checksum, status, last_activity_at, worker_id,
                        config_version, config_checksum, source_config_ref,
                        schema_name, schema_version
                    )
                    VALUES (
                        :ingestion_id, :source_name, :file_name, :checksum,
                        'running', clock_timestamp(), :worker_id,
                        :config_version, :config_checksum, :source_config_ref,
                        :schema_name, :schema_version
                    )
                """),
                {
                    "ingestion_id": ingestion_id,
                    "source_name": snapshot.source_name,
                    "file_name": snapshot.source_file_name,
                    "checksum": snapshot.file_checksum,
                    "worker_id": setup_worker,
                    "config_version": bundle.config_version,
                    "config_checksum": bundle.config_checksum,
                    "source_config_ref": bundle.source_config_ref,
                    "schema_name": bundle.source.data.schema_name,
                    "schema_version": str(bundle.source.data.schema_version),
                },
            )
            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_leases (
                        ingestion_id, worker_id, lease_generation,
                        last_activity_at, lease_expires_at, status
                    )
                    VALUES (
                        :ingestion_id, :worker_id, 1, clock_timestamp(),
                        clock_timestamp() + INTERVAL '10 minutes', 'active'
                    )
                """),
                {"ingestion_id": ingestion_id, "worker_id": setup_worker},
            )
            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_snapshots (
                        snapshot_id, source_name, source_file_name, file_format,
                        staging_path, storage_path, file_checksum, size_bytes,
                        status, recovery_attempts, recovery_lease_generation,
                        recovery_worker_id, recovery_lease_expires_at
                    )
                    VALUES (
                        :snapshot_id, :source_name, :file_name, :file_format,
                        :staging_path, :storage_path, :checksum, :size_bytes,
                        'registration_pending', :attempts, :generation,
                        :recovery_worker,
                        CASE
                            WHEN :expired_lease
                            THEN clock_timestamp() - INTERVAL '1 second'
                            ELSE NULL
                        END
                    )
                """),
                {
                    "snapshot_id": snapshot.snapshot_id,
                    "source_name": snapshot.source_name,
                    "file_name": snapshot.source_file_name,
                    "file_format": snapshot.file_format,
                    "staging_path": str(snapshot.staging_path),
                    "storage_path": str(snapshot.storage_path),
                    "checksum": snapshot.file_checksum,
                    "size_bytes": snapshot.size_bytes,
                    "attempts": 1 if expired_lease else 0,
                    "generation": 1 if expired_lease else 0,
                    "recovery_worker": "previous-worker" if expired_lease else None,
                    "expired_lease": expired_lease,
                },
            )
            connection.execute(
                text("""
                    INSERT INTO audit.ingestion_snapshot_usage (
                        ingestion_id, snapshot_id
                    )
                    VALUES (:ingestion_id, :snapshot_id)
                """),
                {
                    "ingestion_id": ingestion_id,
                    "snapshot_id": snapshot.snapshot_id,
                },
            )
            if expired_lease:
                connection.execute(
                    text("""
                        INSERT INTO audit.snapshot_recovery_logs (
                            recovery_id, snapshot_id, recovery_worker_id,
                            attempt_number, recovery_lease_generation, status
                        )
                        VALUES (
                            :recovery_id, :snapshot_id, 'previous-worker',
                            1, 1, 'running'
                        )
                    """),
                    {
                        "recovery_id": uuid.uuid4(),
                        "snapshot_id": snapshot.snapshot_id,
                    },
                )

        case = {
            "ingestion_id": ingestion_id,
            "snapshot": snapshot,
            "storage": storage,
        }
        created.append(case)
        return case

    yield create

    for case in reversed(created):
        snapshot = case["snapshot"]
        with engine.begin() as connection:
            connection.execute(
                text("""
                    DELETE FROM audit.snapshot_recovery_logs
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot.snapshot_id},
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
                    DELETE FROM audit.ingestion_snapshots
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot.snapshot_id},
            )
            connection.execute(
                text("""
                    DELETE FROM audit.ingestion_runs
                    WHERE ingestion_id = :ingestion_id
                """),
                {"ingestion_id": case["ingestion_id"]},
            )


def make_service(storage: SnapshotStorage, *, max_attempts: int = 5):
    return SnapshotRecoveryService(
        storage=storage,
        database_engine=engine,
        max_attempts=max_attempts,
        lease_duration_seconds=30,
        retry_delay_seconds=0,
        batch_size=10,
    )


def read_state(snapshot_id: uuid.UUID):
    with engine.connect() as connection:
        snapshot = (
            connection.execute(
                text("""
                    SELECT
                        status, staging_path, recovery_attempts,
                        recovery_lease_generation, recovery_worker_id,
                        recovery_lease_expires_at, next_recovery_at,
                        last_recovery_error
                    FROM audit.ingestion_snapshots
                    WHERE snapshot_id = :snapshot_id
                """),
                {"snapshot_id": snapshot_id},
            )
            .mappings()
            .one()
        )
        logs = (
            connection.execute(
                text("""
                    SELECT
                        recovery_worker_id, attempt_number,
                        recovery_lease_generation, status,
                        completed_at, error_message
                    FROM audit.snapshot_recovery_logs
                    WHERE snapshot_id = :snapshot_id
                    ORDER BY attempt_number
                """),
                {"snapshot_id": snapshot_id},
            )
            .mappings()
            .all()
        )
    return snapshot, logs


@pytest.mark.parametrize("damage", ["missing", "corrupt"])
def test_missing_or_corrupt_snapshot_is_failed_and_retryable(
    tmp_path, snapshot_factory, damage
):
    case = snapshot_factory(tmp_path)
    snapshot = case["snapshot"]

    if damage == "missing":
        snapshot.staging_path.unlink()
    else:
        snapshot.staging_path.write_bytes(b"corrupted snapshot contents")

    result = make_service(case["storage"]).recover_pending_snapshots(
        worker_id=f"recovery-{damage}-{uuid.uuid4().hex[:8]}"
    )
    state, logs = read_state(snapshot.snapshot_id)

    assert result.claimed == 1
    assert result.failed == 1
    assert result.succeeded == result.skipped == 0
    assert result.manual_intervention_required == 0
    assert state["status"] == "registration_pending"
    assert state["recovery_attempts"] == 1
    assert state["recovery_worker_id"] is None
    assert state["recovery_lease_expires_at"] is None
    assert state["next_recovery_at"] is not None
    assert state["last_recovery_error"]
    assert len(logs) == 1
    assert logs[0]["status"] == "failed"
    assert logs[0]["completed_at"] is not None
    assert logs[0]["error_message"]


def test_existing_permanent_snapshot_is_reconciled_idempotently(
    tmp_path, snapshot_factory
):
    case = snapshot_factory(tmp_path)
    snapshot = case["snapshot"]

    # Simulate a crash after the atomic rename but before DB publication.
    case["storage"].finalize(snapshot)
    assert snapshot.storage_path.is_file()
    assert not snapshot.staging_path.exists()

    result = make_service(case["storage"]).recover_pending_snapshots(
        worker_id=f"recovery-existing-{uuid.uuid4().hex[:8]}"
    )
    state, logs = read_state(snapshot.snapshot_id)

    assert result.claimed == 1
    assert result.succeeded == 1
    assert result.failed == result.skipped == 0
    assert state["status"] == "available"
    assert state["staging_path"] is None
    assert state["recovery_worker_id"] is None
    assert state["recovery_lease_expires_at"] is None
    assert snapshot.storage_path.is_file()
    assert len(logs) == 1
    assert logs[0]["status"] == "succeeded"


def test_expired_lease_takeover_fences_stale_worker(tmp_path, snapshot_factory):
    case = snapshot_factory(tmp_path, expired_lease=True)
    snapshot = case["snapshot"]
    service = make_service(case["storage"])

    claims = service._claim_batch("replacement-worker")
    assert len(claims) == 1
    replacement_claim = claims[0]
    assert replacement_claim.attempt_number == 2
    assert replacement_claim.lease_generation == 2

    stale_claim = replace(
        replacement_claim,
        worker_id="previous-worker",
        lease_generation=1,
    )
    with pytest.raises(RuntimeError, match="no longer owns"):
        service._complete_recovery(stale_claim, snapshot)

    assert service._process_claim(replacement_claim) == "succeeded"
    state, logs = read_state(snapshot.snapshot_id)

    assert state["status"] == "available"
    assert state["recovery_attempts"] == 2
    assert state["recovery_lease_generation"] == 2
    assert [log["status"] for log in logs] == ["skipped", "succeeded"]
    assert all(log["completed_at"] is not None for log in logs)


def test_two_workers_cannot_claim_the_same_snapshot(tmp_path, snapshot_factory):
    case = snapshot_factory(tmp_path)
    barrier = threading.Barrier(2)

    def claim(worker_id: str):
        service = make_service(case["storage"])
        barrier.wait(timeout=10)
        return service._claim_batch(worker_id)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(claim, "concurrent-worker-a"),
            executor.submit(claim, "concurrent-worker-b"),
        ]
        claims_a, claims_b = [future.result(timeout=30) for future in futures]

    claims = claims_a + claims_b
    assert len(claims) == 1
    assert claims[0].worker_id in {
        "concurrent-worker-a",
        "concurrent-worker-b",
    }

    state, logs = read_state(case["snapshot"].snapshot_id)
    assert state["recovery_attempts"] == 1
    assert len(logs) == 1
    assert logs[0]["status"] == "running"


def test_final_recovery_failure_requires_manual_intervention(
    tmp_path, snapshot_factory
):
    case = snapshot_factory(tmp_path)
    snapshot = case["snapshot"]
    snapshot.staging_path.unlink()

    result = make_service(case["storage"], max_attempts=1).recover_pending_snapshots(
        worker_id=f"recovery-final-{uuid.uuid4().hex[:8]}"
    )
    state, logs = read_state(snapshot.snapshot_id)

    assert result.claimed == 1
    assert result.manual_intervention_required == 1
    assert result.failed == result.skipped == 0
    assert state["status"] == "manual_intervention_required"
    assert state["recovery_attempts"] == 1
    assert state["next_recovery_at"] is None
    assert state["recovery_worker_id"] is None
    assert len(logs) == 1
    assert logs[0]["status"] == "failed"
    assert logs[0]["completed_at"] is not None
    assert logs[0]["error_message"]


def test_exhausted_expired_recovery_closes_abandoned_running_log(
    tmp_path, snapshot_factory
):
    case = snapshot_factory(tmp_path, expired_lease=True)
    snapshot = case["snapshot"]

    result = make_service(case["storage"], max_attempts=1).recover_pending_snapshots(
        worker_id="not-expected-to-claim"
    )
    state, logs = read_state(snapshot.snapshot_id)

    assert result.claimed == 0
    assert state["status"] == "manual_intervention_required"
    assert state["recovery_worker_id"] is None
    assert state["recovery_lease_expires_at"] is None
    assert len(logs) == 1
    assert logs[0]["status"] == "skipped"
    assert logs[0]["completed_at"] is not None
    assert logs[0]["error_message"]


def test_database_failure_after_reconciliation_is_recoverable(
    tmp_path,
    snapshot_factory,
):
    case = snapshot_factory(tmp_path)
    snapshot = case["snapshot"]
    storage = case["storage"]

    service = make_service(storage)

    # First worker claims the snapshot.
    claims = service._claim_batch("first-recovery-worker")
    assert len(claims) == 1

    first_claim = claims[0]

    # Inject a database failure during the publication transaction.
    def fail_before_available_update(
        connection,
        cursor,
        statement,
        parameters,
        context,
        executemany,
    ):
        normalized = statement.lower()

        if (
            "update audit.ingestion_snapshots" in normalized
            and "status = 'available'" in normalized
        ):
            raise OperationalError(
                statement,
                parameters,
                Exception("simulated database failure"),
            )

    event.listen(
        engine,
        "before_cursor_execute",
        fail_before_available_update,
    )

    try:
        with pytest.raises(OperationalError):
            service._process_claim(first_claim)
    finally:
        event.remove(
            engine,
            "before_cursor_execute",
            fail_before_available_update,
        )

    # Filesystem reconciliation succeeded before database publication failed.
    assert snapshot.storage_path.is_file()
    assert not snapshot.staging_path.exists()

    # The database transaction must have rolled back.
    state, logs = read_state(snapshot.snapshot_id)

    assert state["status"] == "registration_pending"
    assert state["recovery_attempts"] == 1
    assert state["recovery_worker_id"] == "first-recovery-worker"
    assert len(logs) == 1
    assert logs[0]["status"] == "running"

    # Simulate expiry of the first worker's recovery lease.
    with engine.begin() as connection:
        connection.execute(
            text("""
                UPDATE audit.ingestion_snapshots
                SET recovery_lease_expires_at =
                    clock_timestamp() - INTERVAL '1 second'
                WHERE snapshot_id = :snapshot_id
            """),
            {"snapshot_id": snapshot.snapshot_id},
        )

    # A replacement worker takes over.
    replacement_claims = service._claim_batch(
        "replacement-recovery-worker"
    )

    assert len(replacement_claims) == 1

    replacement_claim = replacement_claims[0]

    assert replacement_claim.attempt_number == 2
    assert replacement_claim.lease_generation == 2

    # Existing permanent file is verified and recovery completes.
    assert service._process_claim(replacement_claim) == "succeeded"

    state, logs = read_state(snapshot.snapshot_id)

    assert state["status"] == "available"
    assert state["recovery_attempts"] == 2
    assert state["recovery_worker_id"] is None
    assert state["recovery_lease_expires_at"] is None

    assert snapshot.storage_path.is_file()
    assert [log["status"] for log in logs] == [
        "skipped",
        "succeeded",
    ]