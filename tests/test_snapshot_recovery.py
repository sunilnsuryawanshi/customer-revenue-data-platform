import json
import uuid

import pytest

from ingestion.snapshot_manager import SnapshotStorage


@pytest.fixture
def snapshot_setup(tmp_path):
    storage = SnapshotStorage(tmp_path / "snapshots")
    source = tmp_path / "customer.csv"
    source.write_text(
        "customerID,tenure\nTEST-001,17\n",
        encoding="utf-8",
    )

    snapshot = storage.prepare(
        source_path=source,
        source_name="telco_customer",
        ingestion_id=uuid.uuid4(),
    )

    return storage, snapshot


def test_load_manifest_reconstructs_snapshot(snapshot_setup):
    storage, original = snapshot_setup

    recovered = storage.load_manifest(original.snapshot_id)

    assert recovered == original


def test_reconcile_finalizes_staging_file(snapshot_setup):
    storage, snapshot = snapshot_setup

    result = storage.reconcile(snapshot)

    assert result == snapshot.storage_path
    assert result.is_file()
    assert not snapshot.staging_path.exists()


def test_reconcile_accepts_verified_permanent_file(snapshot_setup):
    storage, snapshot = snapshot_setup

    storage.finalize(snapshot)

    result = storage.reconcile(snapshot)

    assert result == snapshot.storage_path
    assert result.is_file()


def test_reconcile_removes_staging_when_permanent_exists(snapshot_setup):
    storage, snapshot = snapshot_setup

    storage.finalize(snapshot)
    snapshot.staging_path.write_bytes(b"duplicate staging file")

    storage.reconcile(snapshot)

    assert snapshot.storage_path.is_file()
    assert not snapshot.staging_path.exists()


def test_reconcile_fails_when_both_files_missing(snapshot_setup):
    storage, snapshot = snapshot_setup

    snapshot.staging_path.unlink()

    with pytest.raises(FileNotFoundError):
        storage.reconcile(snapshot)


def test_reconcile_rejects_corrupted_permanent_file(snapshot_setup):
    storage, snapshot = snapshot_setup

    storage.finalize(snapshot)
    snapshot.storage_path.write_bytes(b"corrupted data")

    with pytest.raises(ValueError, match="checksum mismatch"):
        storage.reconcile(snapshot)


def test_load_manifest_rejects_unexpected_path(snapshot_setup):
    storage, snapshot = snapshot_setup

    manifest_data = json.loads(snapshot.manifest_path.read_text(encoding="utf-8"))

    manifest_data["storage_path"] = str(storage.root / "unexpected.csv")

    snapshot.manifest_path.write_text(
        json.dumps(manifest_data),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="unexpected snapshot paths"):
        storage.load_manifest(snapshot.snapshot_id)
