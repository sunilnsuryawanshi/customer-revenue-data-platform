import hashlib
import json
import uuid
from pathlib import Path

import pytest

from ingestion.snapshot_manager import SnapshotStorage


@pytest.fixture
def storage(tmp_path: Path) -> SnapshotStorage:
    return SnapshotStorage(tmp_path / "snapshots")


@pytest.fixture
def source_file(tmp_path: Path) -> Path:
    path = tmp_path / "customers.csv"
    path.write_bytes(b"customerID,tenure\nC001,12\nC002,24\n")
    return path


def test_prepare_creates_verified_staging_snapshot(
    storage: SnapshotStorage,
    source_file: Path,
) -> None:
    original_bytes = source_file.read_bytes()

    snapshot = storage.prepare(
        source_file,
        "telco_customer",
        uuid.uuid4(),
    )

    assert snapshot.staging_path.is_file()
    assert not snapshot.storage_path.exists()
    assert snapshot.manifest_path.is_file()

    assert snapshot.file_checksum == hashlib.sha256(original_bytes).hexdigest()

    assert snapshot.size_bytes == len(original_bytes)
    assert snapshot.staging_path.read_bytes() == original_bytes
    assert source_file.read_bytes() == original_bytes


def test_manifest_contains_recovery_metadata(
    storage: SnapshotStorage,
    source_file: Path,
) -> None:
    ingestion_id = uuid.uuid4()

    snapshot = storage.prepare(
        source_file,
        "telco_customer",
        ingestion_id,
    )

    manifest = json.loads(snapshot.manifest_path.read_text("utf-8"))

    assert manifest["manifest_version"] == 1
    assert manifest["snapshot_id"] == str(snapshot.snapshot_id)
    assert manifest["ingestion_id"] == str(ingestion_id)
    assert manifest["file_checksum"] == snapshot.file_checksum
    assert manifest["size_bytes"] == snapshot.size_bytes


def test_finalize_moves_file_to_permanent_storage(
    storage: SnapshotStorage,
    source_file: Path,
) -> None:
    snapshot = storage.prepare(
        source_file,
        "telco_customer",
        uuid.uuid4(),
    )

    result = storage.finalize(snapshot)

    assert result == snapshot.storage_path
    assert result.is_file()
    assert not snapshot.staging_path.exists()
    assert snapshot.manifest_path.is_file()


def test_finalize_is_idempotent(
    storage: SnapshotStorage,
    source_file: Path,
) -> None:
    snapshot = storage.prepare(
        source_file,
        "telco_customer",
        uuid.uuid4(),
    )

    first_result = storage.finalize(snapshot)
    second_result = storage.finalize(snapshot)

    assert first_result == second_result
    assert first_result.is_file()


def test_finalize_rejects_modified_staging_file(
    storage: SnapshotStorage,
    source_file: Path,
) -> None:
    snapshot = storage.prepare(
        source_file,
        "telco_customer",
        uuid.uuid4(),
    )

    snapshot.staging_path.write_bytes(b"modified data")

    with pytest.raises(ValueError, match="checksum mismatch"):
        storage.finalize(snapshot)


def test_prepare_rejects_missing_source(
    storage: SnapshotStorage,
    tmp_path: Path,
) -> None:
    with pytest.raises(FileNotFoundError):
        storage.prepare(
            tmp_path / "missing.csv",
            "telco_customer",
            uuid.uuid4(),
        )


def test_prepare_rejects_unsupported_format(
    storage: SnapshotStorage,
    tmp_path: Path,
) -> None:
    source = tmp_path / "customers.txt"
    source.write_text("not supported", encoding="utf-8")

    with pytest.raises(ValueError, match="Unsupported source format"):
        storage.prepare(
            source,
            "telco_customer",
            uuid.uuid4(),
        )


def test_prepare_rejects_empty_file(
    storage: SnapshotStorage,
    tmp_path: Path,
) -> None:
    source = tmp_path / "empty.csv"
    source.touch()

    with pytest.raises(ValueError, match="Empty source files"):
        storage.prepare(
            source,
            "telco_customer",
            uuid.uuid4(),
        )


def test_prepare_rejects_symbolic_link(
    storage: SnapshotStorage,
    source_file: Path,
    tmp_path: Path,
) -> None:
    link = tmp_path / "linked.csv"

    try:
        link.symlink_to(source_file)
    except (OSError, NotImplementedError):
        pytest.skip("Symbolic links are not available in this environment.")

    with pytest.raises(ValueError, match="Symbolic-link"):
        storage.prepare(
            link,
            "telco_customer",
            uuid.uuid4(),
        )


def test_prepare_does_not_change_original_file(
    storage: SnapshotStorage,
    source_file: Path,
) -> None:
    original_bytes = source_file.read_bytes()
    original_checksum = hashlib.sha256(original_bytes).hexdigest()

    snapshot = storage.prepare(
        source_file,
        "telco_customer",
        uuid.uuid4(),
    )

    assert source_file.read_bytes() == original_bytes
    assert hashlib.sha256(source_file.read_bytes()).hexdigest() == (original_checksum)
    assert snapshot.file_checksum == original_checksum
