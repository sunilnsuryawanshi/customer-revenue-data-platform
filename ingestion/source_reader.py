import hashlib
from dataclasses import dataclass
from pathlib import Path
from zipfile import BadZipFile

import pandas as pd 

@dataclass
class SourceFile:
    """Represents a loaded source file and its metadata."""

    data: pd.DataFrame
    file_name: str
    file_format: str
    checksum: str
    row_count: int
    column_count: int


def calculate_checksum(file_path: Path) -> str:
    """Calculate the SHA-256 checksum of a file."""

    sha256 = hashlib.sha256()

    with file_path.open("rb") as source:
        for chunk in iter(lambda: source.read(8192), b""):
            sha256.update(chunk)


    return sha256.hexdigest()


def read_source_file(file_path: Path) -> SourceFile:
    """
    Read a supported source file and return its data and metadata.
    
    Supported formats: CSV. XLSX, JSON.
    """

    file_path = Path(file_path)

    if not file_path.exists():
        raise FileNotFoundError(f"Source file not found: {file_path}")

    if not file_path.is_file():
        raise ValueError(f"Source path is not a file: {file_path}")

    file_format = file_path.suffix.lower().lstrip(".")

    if file_format not in {"csv", "xlsx", "json"}:
        raise ValueError(
            f"Unsupported file format: .{file_format}"
        )

    if file_path.stat().st_size == 0:
        raise ValueError(f"Source file is empty: {file_path}")

    checksum = calculate_checksum(file_path)

    try:
        if file_format == "csv":
            data = pd.read_csv(
                file_path,
                dtype=str,
                keep_default_na=False,
            )

        elif file_format == "xlsx":
            data = pd.read_excel(
                file_path,
                sheet_name=0,
                dtype=str,
                keep_default_na=False,
            )

        else:
            data = pd.read_json(file_path)

    except (
        pd.errors.ParserError,
        pd.errors.EmptyDataError,
        ValueError,
        BadZipFile,
    ) as exc:
        raise ValueError(
            f"Unable to parse {file_format.upper()} file: {file_path}"
        ) from exc

    return SourceFile(
        data=data,
        file_name=file_path.name,
        file_format=file_format,
        checksum=checksum,
        row_count=len(data),
        column_count=len(data.columns),
    )