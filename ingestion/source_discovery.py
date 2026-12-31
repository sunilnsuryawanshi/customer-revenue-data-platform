
import time
from fnmatch import fnmatchcase
from pathlib import Path

from config.config_loader import BASE_DIR, SourceConfig


class SourceDiscovery:
    """Discover and validate eligible files for a configured source."""

    def __init__(
        self,
        source_config: SourceConfig,
        min_file_age_seconds: int = 60,
        project_root: Path = BASE_DIR,
    ) -> None:
        if min_file_age_seconds < 0:
            raise ValueError("Minimum file age cannot be negative.")

        self.source_config = source_config
        self.min_file_age_seconds = min_file_age_seconds

        configured_directory = Path(
            source_config.landing_directory
        ).expanduser()

        if not configured_directory.is_absolute():
            configured_directory = project_root / configured_directory

        self.landing_directory = configured_directory.resolve()

    def validate_file(self, file_name: str) -> Path:
        """Validate a filename and return its resolved source path."""

        if (
            not file_name
            or Path(file_name).name != file_name
            or "/" in file_name
            or "\\" in file_name
        ):
            raise ValueError("Invalid incoming filename.")

        landing_root = self.landing_directory
        source_path = (landing_root / file_name).resolve(strict=True)

        try:
            source_path.relative_to(landing_root)
        except ValueError as exc:
            raise ValueError(
                "Source file must belong to the configured landing directory."
            ) from exc

        if not source_path.is_file():
            raise ValueError("Source path is not a regular file.")

        if not self._matches_source(source_path):
            raise ValueError(
                f"File does not match the configured source: {file_name}"
            )

        return source_path

    def discover(
        self,
        manual_file_name: str | None = None,
        current_time: float | None = None,
    ) -> list[Path]:
        """
        Discover eligible incoming files.

        Manual selections bypass the stability window, but still undergo
        filename, path, pattern and format validation.
        """

        self.landing_directory.mkdir(
            parents=True,
            exist_ok=True,
        )

        if manual_file_name is not None:
            return [self.validate_file(manual_file_name)]

        now = time.time() if current_time is None else current_time

        discovered = []

        for candidate in sorted(self.landing_directory.iterdir()):
            if candidate.name.startswith("."):
                continue

            if not candidate.is_file():
                continue

            if not self._matches_source(candidate):
                continue

            try:
                source_path = self.validate_file(candidate.name)
                file_age = now - source_path.stat().st_mtime
            except (FileNotFoundError, OSError, ValueError):
                # The file may have moved or changed during discovery.
                continue

            if file_age < self.min_file_age_seconds:
                continue

            discovered.append(source_path)

        return discovered

    def _matches_source(self, file_path: Path) -> bool:
        """Check configured filename patterns and supported formats."""

        file_format = file_path.suffix.lower().lstrip(".")

        if file_format not in self.source_config.supported_formats:
            return False

        return any(
            fnmatchcase(file_path.name, pattern)
            for pattern in self.source_config.file_patterns
        )
