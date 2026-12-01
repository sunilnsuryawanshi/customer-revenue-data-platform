import hashlib
import json
import os
import stat
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from config.config_loader import BASE_DIR, CONFIG_DIR, load_config_bundle

SUPPORTED_FORMATS = {"csv", "xlsx", "json"}
COPY_CHUNK_SIZE = 1024 * 1024


@dataclass(frozen=True, slots=True)
class PreparedSnapshot:
    snapshot_id: uuid.UUID
    ingestion_id: uuid.UUID
    source_name: str
    source_file_name: str
    file_format: str
    staging_path: Path
    storage_path: Path
    manifest_path: Path
    file_checksum: str
    size_bytes: int


class SnapshotStorage:
    """Create and finalize immutable local source snapshots."""

    def __init__(self, snapshot_directory: Path) -> None:
        self.root = Path(snapshot_directory).expanduser().resolve()
        self.staging_directory = self.root / ".staging"
        self.objects_directory = self.root / "objects"

        self.staging_directory.mkdir(parents=True, exist_ok=True)
        self.objects_directory.mkdir(parents=True, exist_ok=True)

        if self.staging_directory.stat().st_dev != self.objects_directory.stat().st_dev:
            raise OSError(
                "Staging and permanent snapshot directories "
                "must be on the same filesystem."
            )

    @classmethod
    def from_config(
        cls,
        config_dir: Path = CONFIG_DIR,
    ) -> "SnapshotStorage":
        bundle = load_config_bundle(config_dir=config_dir)
        configured_path = Path(bundle.ingestion.data.snapshot_directory).expanduser()

        if not configured_path.is_absolute():
            configured_path = BASE_DIR / configured_path

        return cls(configured_path)

    @staticmethod
    def _fsync_directory(directory: Path) -> None:
        """Persist directory metadata where directory fsync is supported."""
        if os.name == "nt":
            return

        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    @staticmethod
    def _file_digest(path: Path) -> tuple[str, int]:
        digest = hashlib.sha256()
        size = 0

        with path.open("rb") as file:
            for chunk in iter(
                lambda: file.read(COPY_CHUNK_SIZE),
                b"",
            ):
                digest.update(chunk)
                size += len(chunk)

        return digest.hexdigest(), size

    @staticmethod
    def _verify_file(
        path: Path,
        expected_checksum: str,
        expected_size: int,
    ) -> None:
        if not path.is_file():
            raise FileNotFoundError(f"Snapshot file does not exist: {path}")

        actual_checksum, actual_size = SnapshotStorage._file_digest(path)

        if actual_checksum != expected_checksum:
            raise ValueError(f"Snapshot checksum mismatch: {path}")

        if actual_size != expected_size:
            raise ValueError(f"Snapshot size mismatch: {path}")

    def _write_manifest(
        self,
        snapshot: PreparedSnapshot,
    ) -> None:
        manifest_data: dict[str, Any] = {
            "manifest_version": 1,
            "snapshot_id": str(snapshot.snapshot_id),
            "ingestion_id": str(snapshot.ingestion_id),
            "source_name": snapshot.source_name,
            "source_file_name": snapshot.source_file_name,
            "file_format": snapshot.file_format,
            "staging_path": str(snapshot.staging_path),
            "storage_path": str(snapshot.storage_path),
            "file_checksum": snapshot.file_checksum,
            "size_bytes": snapshot.size_bytes,
        }

        temporary_manifest = snapshot.manifest_path.with_suffix(".manifest.tmp")
        payload = json.dumps(
            manifest_data,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")

        with temporary_manifest.open("xb") as file:
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())

        os.replace(temporary_manifest, snapshot.manifest_path)
        self._fsync_directory(self.staging_directory)

    def prepare(
        self,
        source_path: Path,
        source_name: str,
        ingestion_id: uuid.UUID,
    ) -> PreparedSnapshot:
        """Copy and verify a source file without modifying the original."""
        source = Path(source_path).expanduser()

        if source.is_symlink():
            raise ValueError("Symbolic-link source files are not supported.")

        if not source.exists():
            raise FileNotFoundError(f"Source file not found: {source}")

        if not source.is_file():
            raise ValueError(f"Source path is not a regular file: {source}")

        if not source_name or len(source_name) > 100:
            raise ValueError("source_name must contain 1–100 characters.")

        file_format = source.suffix.lower().lstrip(".")

        if file_format not in SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported source format: {file_format or '(none)'}")

        if len(source.name) > 255:
            raise ValueError("Source filename exceeds 255 characters.")

        snapshot_id = uuid.uuid4()
        staging_path = self.staging_directory / f"{snapshot_id}.part"
        storage_path = self.objects_directory / (f"{snapshot_id}.{file_format}")
        manifest_path = self.staging_directory / (f"{snapshot_id}.manifest.json")

        digest = hashlib.sha256()
        size_bytes = 0
        staging_created = False

        try:
            source_before = source.lstat()

            if not stat.S_ISREG(source_before.st_mode):
                raise ValueError("Source must be a regular file.")

            with source.open("rb") as source_file:
                initial_stat = os.fstat(source_file.fileno())

                descriptor = os.open(
                    staging_path,
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                    0o600,
                )
                staging_created = True

                with os.fdopen(descriptor, "wb") as destination:
                    for chunk in iter(
                        lambda: source_file.read(COPY_CHUNK_SIZE),
                        b"",
                    ):
                        destination.write(chunk)
                        digest.update(chunk)
                        size_bytes += len(chunk)

                    destination.flush()
                    os.fsync(destination.fileno())

                final_stat = os.fstat(source_file.fileno())

            source_after = source.stat()

            before_identity = (
                initial_stat.st_dev,
                initial_stat.st_ino,
                initial_stat.st_size,
                initial_stat.st_mtime_ns,
            )
            after_identity = (
                final_stat.st_dev,
                final_stat.st_ino,
                final_stat.st_size,
                final_stat.st_mtime_ns,
            )
            path_identity = (
                source_after.st_dev,
                source_after.st_ino,
                source_after.st_size,
                source_after.st_mtime_ns,
            )

            if before_identity != after_identity:
                raise RuntimeError(
                    "Source file changed while the snapshot was being copied."
                )

            if after_identity != path_identity:
                raise RuntimeError("Source path changed during snapshot creation.")

            if size_bytes == 0:
                raise ValueError("Empty source files cannot be snapshotted.")

            snapshot = PreparedSnapshot(
                snapshot_id=snapshot_id,
                ingestion_id=ingestion_id,
                source_name=source_name,
                source_file_name=source.name,
                file_format=file_format,
                staging_path=staging_path,
                storage_path=storage_path,
                manifest_path=manifest_path,
                file_checksum=digest.hexdigest(),
                size_bytes=size_bytes,
            )

            self._verify_file(
                staging_path,
                snapshot.file_checksum,
                snapshot.size_bytes,
            )
            self._write_manifest(snapshot)
            return snapshot

        except Exception:
            if staging_created:
                staging_path.unlink(missing_ok=True)

            manifest_path.unlink(missing_ok=True)
            raise

    def finalize(self, snapshot: PreparedSnapshot) -> Path:
        """Atomically move a verified staging file to permanent storage."""
        if (
            snapshot.staging_path.parent != self.staging_directory
            or snapshot.storage_path.parent != self.objects_directory
            or snapshot.manifest_path.parent != self.staging_directory
        ):
            raise ValueError("Snapshot paths are outside managed directories.")

        if snapshot.storage_path.exists():
            self._verify_file(
                snapshot.storage_path,
                snapshot.file_checksum,
                snapshot.size_bytes,
            )
            snapshot.staging_path.unlink(missing_ok=True)
            return snapshot.storage_path

        self._verify_file(
            snapshot.staging_path,
            snapshot.file_checksum,
            snapshot.size_bytes,
        )

        os.replace(snapshot.staging_path, snapshot.storage_path)

        self._fsync_directory(self.staging_directory)
        self._fsync_directory(self.objects_directory)

        self._verify_file(
            snapshot.storage_path,
            snapshot.file_checksum,
            snapshot.size_bytes,
        )

        return snapshot.storage_path

    def discard_prepared(self, snapshot: PreparedSnapshot) -> None:
        """Remove an unregistered staging snapshot and its manifest."""
        if (
            snapshot.staging_path.parent != self.staging_directory
            or snapshot.manifest_path.parent != self.staging_directory
        ):
            raise ValueError("Snapshot paths are outside the staging directory.")

        snapshot.staging_path.unlink(missing_ok=True)
        snapshot.manifest_path.unlink(missing_ok=True)

        self._fsync_directory(self.staging_directory)

    def load_manifest(self, snapshot_id: uuid.UUID) -> PreparedSnapshot:
        """Load and validate a snapshot manifest using generated paths."""
        manifest_path = self.staging_directory / f"{snapshot_id}.manifest.json"

        with manifest_path.open("r", encoding="utf-8") as file:
            data = json.load(file)

        if data.get("manifest_version") != 1:
            raise ValueError("Unsupported snapshot manifest version.")

        manifest_snapshot_id = uuid.UUID(data["snapshot_id"])

        if manifest_snapshot_id != snapshot_id:
            raise ValueError("Manifest snapshot ID does not match.")

        ingestion_id = uuid.UUID(data["ingestion_id"])
        file_format = data["file_format"]

        if file_format not in SUPPORTED_FORMATS:
            raise ValueError("Manifest contains an unsupported file format.")

        source_name = data["source_name"]
        source_file_name = data["source_file_name"]
        checksum = data["file_checksum"]
        size_bytes = data["size_bytes"]

        if not isinstance(source_name, str) or not 1 <= len(source_name) <= 100:
            raise ValueError("Invalid manifest source name.")

        if (
            not isinstance(source_file_name, str)
            or not 1 <= len(source_file_name) <= 255
        ):
            raise ValueError("Invalid manifest filename.")

        if (
            not isinstance(checksum, str)
            or len(checksum) != 64
            or any(char not in "0123456789abcdef" for char in checksum)
        ):
            raise ValueError("Invalid manifest SHA-256 checksum.")

        if type(size_bytes) is not int or size_bytes <= 0:
            raise ValueError("Invalid manifest file size.")

        expected_staging = self.staging_directory / f"{snapshot_id}.part"
        expected_storage = self.objects_directory / f"{snapshot_id}.{file_format}"

        staging_path = Path(data["staging_path"])
        storage_path = Path(data["storage_path"])

        if staging_path != expected_staging or storage_path != expected_storage:
            raise ValueError("Manifest contains unexpected snapshot paths.")

        if Path(source_file_name).name != source_file_name:
            raise ValueError("Manifest filename must not contain a path.")

        return PreparedSnapshot(
            snapshot_id=snapshot_id,
            ingestion_id=ingestion_id,
            source_name=source_name,
            source_file_name=source_file_name,
            file_format=file_format,
            staging_path=staging_path,
            storage_path=storage_path,
            manifest_path=manifest_path,
            file_checksum=checksum,
            size_bytes=size_bytes,
        )

    def reconcile(self, snapshot: PreparedSnapshot) -> Path:
        """Verify and finalize a snapshot after an interrupted registration."""
        if (
            snapshot.staging_path.parent != self.staging_directory
            or snapshot.storage_path.parent != self.objects_directory
            or snapshot.manifest_path.parent != self.staging_directory
        ):
            raise ValueError("Snapshot paths are outside managed directories.")

        if snapshot.storage_path.exists():
            self._verify_file(
                snapshot.storage_path,
                snapshot.file_checksum,
                snapshot.size_bytes,
            )

            if snapshot.staging_path.exists():
                snapshot.staging_path.unlink()
                self._fsync_directory(self.staging_directory)

            return snapshot.storage_path

        if not snapshot.staging_path.exists():
            raise FileNotFoundError(
                "Neither staging nor permanent snapshot file exists."
            )

        self._verify_file(
            snapshot.staging_path,
            snapshot.file_checksum,
            snapshot.size_bytes,
        )

        os.replace(snapshot.staging_path, snapshot.storage_path)

        self._fsync_directory(self.staging_directory)
        self._fsync_directory(self.objects_directory)

        self._verify_file(
            snapshot.storage_path,
            snapshot.file_checksum,
            snapshot.size_bytes,
        )

        return snapshot.storage_path
