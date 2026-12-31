from dataclasses import dataclass
from typing import Iterator, Protocol

import pandas as pd

@dataclass(frozen=True, slots=True)
class SourceMetadata:
    """Identifies a source independently of its physical format."""

    source_type: str
    source_name: str
    source_object: str


@dataclass(frozen=True, slots=True)
class SourceBatch:
    """A batch of records with their original source locations."""

    data: pd.DataFrame
    records: list[dict]
    source_row_numbers: list[int]
    source_locations: list[dict]

    @property
    def row_count(self) -> int:
        return len(self.records)


class SourceAdapter(Protocol):
    """Interface implemented by source-specific batch readers."""

    metadata: SourceMetadata

    def iter_batches(self) -> Iterator[SourceBatch]:
        """Yield records in batches."""
        ...