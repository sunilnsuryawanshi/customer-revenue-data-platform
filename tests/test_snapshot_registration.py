import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_registration import SnapshotRegistrationService


class FakeResult:
    def __init__(
        self,
        scalar=None,
        row=None,
        rowcount=1,
    ):
        self._scalar = scalar
        self._row = row
        self.rowcount = rowcount

    def scalar_one_or_none(self):
        return self._scalar

    def first(self):
        return self._row


class FakeTransaction:
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self.connection

    def __exit__(self, exc_type, exc_value, traceback):
        return False


@pytest.fixture
def source_file(tmp_path: Path) -> Path:
    source = tmp_path / "customers.csv"
    source.write_bytes(b"customerID,tenure\nC001,12\nC002,24\n")
    return source


@pytest.fixture
def storage(tmp_path: Path) -> SnapshotStorage:
    return SnapshotStorage(tmp_path / "snapshots")


@pytest.fixture
def fake_engine():
    connection = MagicMock()
    engine = MagicMock()

    engine.begin.side_effect = lambda: FakeTransaction(connection)

    return engine, connection


def test_successful_snapshot_registration(
    source_file,
    storage,
    fake_engine,
):
    engine, connection = fake_engine
    ingestion_id = uuid.uuid4()

    connection.execute.side_effect = [
        FakeResult(scalar=ingestion_id),
        FakeResult(rowcount=1),
        FakeResult(rowcount=1),
        FakeResult(rowcount=1),
        FakeResult(
            row=SimpleNamespace(
                worker_id="worker-01",
                lease_generation=1,
                lease_status="active",
                lease_valid=True,
                ingestion_status="running",
            )
        ),
        FakeResult(rowcount=1),
    ]

    service = SnapshotRegistrationService(
        storage=storage,
        database_engine=engine,
    )

    result = service.register(source_file, "worker-01")

    assert result.status == "available"
    assert result.snapshot_id is not None
    assert result.storage_path.is_file()
    assert not list(storage.staging_directory.glob("*.manifest.json"))

    assert connection.execute.call_count == 6
    assert engine.begin.call_count == 2


def test_duplicate_source_is_skipped(
    source_file,
    storage,
    fake_engine,
):
    engine, connection = fake_engine

    connection.execute.side_effect = [
        FakeResult(scalar=None),
        FakeResult(rowcount=1),
    ]

    service = SnapshotRegistrationService(
        storage=storage,
        database_engine=engine,
    )

    result = service.register(source_file, "worker-01")

    assert result.status == "skipped"
    assert result.snapshot_id is None
    assert result.storage_path is None
    assert result.skip_reason is not None

    assert not list(storage.staging_directory.glob("*.part"))
    assert not list(storage.staging_directory.glob("*.manifest.json"))

    assert connection.execute.call_count == 2
    assert engine.begin.call_count == 1


def test_finalization_failure_preserves_recovery_manifest(
    source_file,
    storage,
    fake_engine,
    monkeypatch,
):
    engine, connection = fake_engine
    ingestion_id = uuid.uuid4()

    connection.execute.side_effect = [
        FakeResult(scalar=ingestion_id),
        FakeResult(rowcount=1),
        FakeResult(rowcount=1),
        FakeResult(rowcount=1),
    ]

    def fail_finalization(snapshot):
        raise OSError("Simulated filesystem failure.")

    monkeypatch.setattr(storage, "finalize", fail_finalization)

    service = SnapshotRegistrationService(
        storage=storage,
        database_engine=engine,
    )

    with pytest.raises(OSError, match="Simulated filesystem failure"):
        service.register(source_file, "worker-01")

    assert list(storage.staging_directory.glob("*.part"))
    assert list(storage.staging_directory.glob("*.manifest.json"))

    # Only the registration transaction was opened.
    # No availability update was attempted.
    assert engine.begin.call_count == 1
    assert connection.execute.call_count == 4


def test_expired_lease_prevents_snapshot_availability(
    source_file,
    storage,
    fake_engine,
):
    engine, connection = fake_engine
    ingestion_id = uuid.uuid4()

    connection.execute.side_effect = [
        FakeResult(scalar=ingestion_id),
        FakeResult(rowcount=1),
        FakeResult(rowcount=1),
        FakeResult(rowcount=1),
        FakeResult(
            row=SimpleNamespace(
                worker_id="worker-01",
                lease_generation=1,
                lease_status="active",
                lease_valid=False,
                ingestion_status="running",
            )
        ),
    ]

    service = SnapshotRegistrationService(
        storage=storage,
        database_engine=engine,
    )

    with pytest.raises(RuntimeError, match="valid ingestion lease"):
        service.register(source_file, "worker-01")

    assert list(storage.objects_directory.iterdir())
    assert list(storage.staging_directory.glob("*.manifest.json"))

    # The permanent file exists, but the database publication failed.
    # Recovery must reconcile this registration_pending snapshot.
    assert engine.begin.call_count == 2
    assert connection.execute.call_count == 5


def test_empty_worker_id_is_rejected(
    source_file,
    storage,
    fake_engine,
):
    engine, _ = fake_engine

    service = SnapshotRegistrationService(
        storage=storage,
        database_engine=engine,
    )

    with pytest.raises(ValueError, match="cannot be empty"):
        service.register(source_file, " ")

    engine.begin.assert_not_called()
