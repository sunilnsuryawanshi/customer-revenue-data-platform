from pathlib import Path
from typing import Iterator

from ingestion.contracts.source import SourceBatch, SourceMetadata
from ingestion.source_reader import iter_source_batches


class FileSourceAdapter:
    """Adapts CSV, XLSX and JSON files to the common source interface."""

    def __init__(
        self,
        file_path: Path,
        source_config,
        schema: dict,
        batch_size: int,
    ) -> None:
        self.file_path = Path(file_path)
        self.source_config = source_config
        self.schema = schema
        self.batch_size = batch_size

        source_name = (
            source_config.get("name", "file_source")
            if isinstance(source_config, dict)
            else getattr(source_config, "name", "file_source")
        )

        self.metadata = SourceMetadata(
            source_type="file",
            source_name=source_name,
            source_object=str(self.file_path),
        )

    def iter_batches(self) -> Iterator[SourceBatch]:
        """Yield batches using the existing file reader."""

        yield from iter_source_batches(
            file_path=self.file_path,
            source_config=self.source_config,
            schema=self.schema,
            batch_size=self.batch_size,
        )