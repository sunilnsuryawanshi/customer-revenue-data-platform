import uuid

import pytest

from ingestion.snapshot_manager import SnapshotStorage
from ingestion.snapshot_recovery import SnapshotRecoveryService


@pytest.fixture
def recovery_setup(tmp_path):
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

    metadata = {
        "snapshot_id": snapshot.snapshot_id,
        "source_name": snapshot.source_name,
        "source_file_name": snapshot.source_file_name,
        "file_format": snapshot.file_format,
        "staging_path": str(snapshot.staging_path),
        "storage_path": str(snapshot.storage_path),
        "file_checksum": snapshot.file_checksum,
        "size_bytes": snapshot.size_bytes,
    }

    return storage, snapshot, metadata


def test_manifest_metadata_matches_database(recovery_setup):
    _, snapshot, metadata = recovery_setup

    SnapshotRecoveryService._validate_manifest_metadata(
        snapshot,
        metadata,
    )


def test_manifest_metadata_rejects_checksum_mismatch(recovery_setup):
    _, snapshot, metadata = recovery_setup
    metadata["file_checksum"] = "0" * 64

    with pytest.raises(ValueError, match="does not match"):
        SnapshotRecoveryService._validate_manifest_metadata(
            snapshot,
            metadata,
        )


def test_manifest_metadata_rejects_storage_path_mismatch(recovery_setup):
    _, snapshot, metadata = recovery_setup
    metadata["storage_path"] = "unexpected.csv"

    with pytest.raises(ValueError, match="does not match"):
        SnapshotRecoveryService._validate_manifest_metadata(
            snapshot,
            metadata,
        )


def test_manifest_metadata_rejects_snapshot_id_mismatch(recovery_setup):
    _, snapshot, metadata = recovery_setup
    metadata["snapshot_id"] = uuid.uuid4()

    with pytest.raises(ValueError, match="does not match"):
        SnapshotRecoveryService._validate_manifest_metadata(
            snapshot,
            metadata,
        )


@pytest.mark.parametrize(
    "worker_id",
    [
        "",
        "   ",
        "x" * 101,
    ],
)
def test_recovery_rejects_invalid_worker_id(worker_id):
    with pytest.raises(ValueError):
        SnapshotRecoveryService._validate_worker_id(worker_id)
