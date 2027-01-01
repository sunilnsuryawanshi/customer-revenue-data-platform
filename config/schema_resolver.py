
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from config.schema_loader import load_schema_with_checksum

SCHEMA_DIRECTORY = Path(__file__).resolve().parent / "schemas"


@dataclass(frozen=True, slots=True)
class ResolvedSchema:
    """A schema verified against registered ingestion metadata."""

    name: str
    version: int
    path: Path
    checksum: str
    schema: dict[str, Any]


def resolve_schema(
    schema_name: str,
    expected_version: int,
    schema_directory: Path = SCHEMA_DIRECTORY,
) -> ResolvedSchema:
    """Resolve and verify a registered dataset schema."""

    if (
        not isinstance(schema_name, str)
        or not re.fullmatch(r"[A-Za-z0-9_-]+", schema_name)
    ):
        raise ValueError("Invalid registered schema name.")

    if (
        isinstance(expected_version, bool)
        or not isinstance(expected_version, int)
        or expected_version < 1
    ):
        raise ValueError("Expected schema version must be a positive integer.")

    schema_path = Path(schema_directory) / f"{schema_name}.yaml"

    loaded = load_schema_with_checksum(schema_path)
    schema = loaded.schema

    actual_name = schema["dataset"]["name"]
    actual_version = schema["dataset"]["version"]

    if actual_name != schema_name:
        raise ValueError(
            "Loaded schema name does not match registration."
        )

    if actual_version != expected_version:
        raise ValueError(
            "Loaded schema version does not match registration."
        )

    return ResolvedSchema(
        name=actual_name,
        version=actual_version,
        path=loaded.path,
        checksum=loaded.checksum,
        schema=schema,
    )
