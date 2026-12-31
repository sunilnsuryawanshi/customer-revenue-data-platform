import csv
import hashlib
import json
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from zipfile import BadZipFile

import pandas as pd
from openpyxl import load_workbook


@dataclass
class SourceFile:
    """Represents a loaded source file and its metadata."""

    data: pd.DataFrame
    file_name: str
    file_format: str
    checksum: str
    row_count: int
    column_count: int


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


def calculate_checksum(file_path: Path) -> str:
    """Calculate the SHA-256 checksum of a file."""

    sha256 = hashlib.sha256()

    with Path(file_path).open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def _config_value(config, name: str, default=None):
    """Read a setting from a Pydantic model or dictionary."""

    if isinstance(config, dict):
        return config.get(name, default)

    return getattr(config, name, default)


def _validate_headers(headers: list) -> list[str]:
    """Validate and normalize source column headers."""

    normalized = []

    for header in headers:
        if header is None:
            raise ValueError("Source contains an empty column header.")

        name = str(header).strip()

        if not name:
            raise ValueError("Source contains an empty column header.")

        normalized.append(name)

    if len(normalized) != len(set(normalized)):
        raise ValueError("Source contains duplicate column headers.")

    return normalized


def _schema_columns(schema: dict) -> list[str]:
    """Get column names from the configured dataset schema."""

    columns = schema.get("columns", [])

    if not columns:
        raise ValueError("Dataset schema does not define any columns.")

    return [column["name"] for column in columns]


def _map_row(headers: list[str], values: tuple | list) -> dict:
    """Map source values to column names while preserving extra values."""

    record = {
        header: values[index] if index < len(values) else None
        for index, header in enumerate(headers)
    }

    if len(values) > len(headers):
        for index, value in enumerate(values[len(headers) :], start=1):
            record[f"__extra_column_{index}"] = value

    return record


def _build_batch(
    records: list[dict],
    row_numbers: list[int],
    locations: list[dict],
    headers: list[str],
) -> SourceBatch:
    """Create a DataFrame without losing original record positions."""

    columns = list(headers)

    for record in records:
        for column in record:
            if column not in columns:
                columns.append(column)

    data = pd.DataFrame.from_records(records, columns=columns)

    data.index = pd.Index(
        row_numbers,
        name="source_row_number",
    )

    return SourceBatch(
        data=data,
        records=records,
        source_row_numbers=row_numbers,
        source_locations=locations,
    )


def _yield_batches(
    records_iterator,
    headers: list[str],
    batch_size: int,
):
    """Convert source records into bounded DataFrame batches."""

    records = []
    row_numbers = []
    locations = []
    emitted = False

    for row_number, record, location in records_iterator:
        records.append(record)
        row_numbers.append(row_number)
        locations.append(location)

        if len(records) >= batch_size:
            emitted = True

            yield _build_batch(
                records,
                row_numbers,
                locations,
                headers,
            )

            records = []
            row_numbers = []
            locations = []

    if records:
        emitted = True

        yield _build_batch(
            records,
            row_numbers,
            locations,
            headers,
        )

    if not emitted:
        raise ValueError("Source file contains no data records.")


def _csv_batches(
    file_path: Path,
    source_config,
    schema: dict,
    batch_size: int,
):
    """Read CSV records with logical and physical source positions."""

    encoding = _config_value(source_config, "encoding", "utf-8")
    if encoding.lower().replace("_", "-") == "utf-8":
        encoding = "utf-8-sig"
    delimiter = _config_value(source_config, "delimiter", ",")
    has_header = _config_value(source_config, "has_header", True)
    header_row = _config_value(source_config, "header_row", 1)

    if not isinstance(delimiter, str) or len(delimiter) != 1:
        raise ValueError("CSV delimiter must be exactly one character.")

    if header_row < 1:
        raise ValueError("CSV header_row must be at least 1.")

    try:
        with file_path.open(
            "r",
            encoding=encoding,
            newline="",
        ) as file:
            reader = csv.reader(file, delimiter=delimiter, strict=True,)

            previous_physical_line = 0

            # Skip configured rows before the header or first data row.
            for _ in range(header_row - 1):
                skipped = next(reader, None)

                if skipped is None:
                    raise ValueError("CSV ended before the configured header row.")

                previous_physical_line = reader.line_num

            if has_header:
                header_values = next(reader, None)

                if header_values is None:
                    raise ValueError("CSV does not contain a header row.")

                headers = _validate_headers(header_values)
                first_record_number = header_row + 1
                previous_physical_line = reader.line_num
            else:
                headers = _schema_columns(schema)
                first_record_number = header_row

            def records():
                nonlocal previous_physical_line

                for record_number, values in enumerate(
                    reader,
                    start=first_record_number,
                ):
                    physical_line_end = reader.line_num
                    physical_line_start = previous_physical_line + 1

                    previous_physical_line = physical_line_end

                    yield (
                        record_number,
                        _map_row(headers, values),
                        {
                            "format": "csv",
                            "record_number": record_number,
                            "physical_line_start": physical_line_start,
                            "physical_line_end": physical_line_end,
                        },
                    )

            yield from _yield_batches(
                records(),
                headers,
                batch_size,
            )

    except (csv.Error, UnicodeDecodeError) as exc:
        raise ValueError(f"Unable to parse CSV source: {file_path}") from exc


def _normalize_excel_value(value):
    """Normalize Excel cell values for consistent source validation."""

    if value is None:
        return None

    if isinstance(value, (datetime, date, time)):
        return value.isoformat()

    return str(value)


def _xlsx_batches(
    file_path: Path,
    source_config,
    schema: dict,
    batch_size: int,
):
    """Read XLSX records while preserving actual worksheet row numbers."""

    has_header = _config_value(source_config, "has_header", True)
    header_row = _config_value(source_config, "header_row", 1)
    sheet_name = _config_value(source_config, "sheet_name")

    if header_row < 1:
        raise ValueError("Excel header_row must be at least 1.")

    workbook = None

    try:
        workbook = load_workbook(
            file_path,
            read_only=True,
            data_only=True,
        )

        if sheet_name:
            if sheet_name not in workbook.sheetnames:
                raise ValueError(f"Worksheet '{sheet_name}' was not found.")

            worksheet = workbook[sheet_name]
        else:
            worksheet = workbook.worksheets[0]

        rows = worksheet.iter_rows(values_only=True)

        for _ in range(header_row - 1):
            if next(rows, None) is None:
                raise ValueError("Worksheet ended before the configured header row.")

        if has_header:
            header_values = next(rows, None)

            if header_values is None:
                raise ValueError("Worksheet does not contain a header row.")

            headers = _validate_headers(
                [_normalize_excel_value(value) for value in header_values]
            )

            first_data_row = header_row + 1
        else:
            headers = _schema_columns(schema)
            first_data_row = header_row

        def records():
            for worksheet_row, values in enumerate(
                rows,
                start=first_data_row,
            ):
                normalized_values = tuple(
                    _normalize_excel_value(value) for value in values
                )

                yield (
                    worksheet_row,
                    _map_row(headers, normalized_values),
                    {
                        "format": "xlsx",
                        "sheet_name": worksheet.title,
                        "worksheet_row": worksheet_row,
                    },
                )

        yield from _yield_batches(
            records(),
            headers,
            batch_size,
        )

    except BadZipFile as exc:
        raise ValueError(f"Invalid XLSX source file: {file_path}") from exc

    finally:
        if workbook is not None:
            workbook.close()


def _resolve_json_record_path(data, record_path: str | None):
    """Resolve a configured dotted path to a JSON record array."""

    if not record_path:
        if isinstance(data, list):
            return data

        raise ValueError(
            "JSON root must be an array when record_path is not configured."
        )

    current = data

    for segment in record_path.split("."):
        if isinstance(current, dict) and segment in current:
            current = current[segment]

        elif isinstance(current, list) and segment.isdigit():
            index = int(segment)

            if index >= len(current):
                raise ValueError(f"JSON record_path index '{segment}' is out of range.")

            current = current[index]

        else:
            raise ValueError(f"Unable to resolve JSON record_path: {record_path}")

    return current


def _json_batches(
    file_path: Path,
    source_config,
    batch_size: int,
):
    """Read JSON records from a root or configured nested array."""

    encoding = _config_value(source_config, "encoding", "utf-8")
    record_path = _config_value(source_config, "record_path")

    try:
        with file_path.open("r", encoding=encoding) as file:
            document = json.load(file)

    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"Unable to parse JSON source: {file_path}") from exc

    records = _resolve_json_record_path(document, record_path)

    if not isinstance(records, list):
        raise TypeError("Configured JSON record path must resolve to an array.")

    if not all(isinstance(record, dict) for record in records):
        raise ValueError("Every JSON source record must be an object.")

    if not records:
        raise ValueError("JSON source contains no data records.")

    headers = list(dict.fromkeys(key for record in records for key in record))

    def record_iterator():
        for position, record in enumerate(records, start=1):
            yield (
                position,
                record,
                {
                    "format": "json",
                    "record_position": position,
                    "record_path": record_path,
                },
            )

    yield from _yield_batches(
        record_iterator(),
        headers,
        batch_size,
    )


def iter_source_batches(
    file_path: Path,
    source_config,
    schema: dict,
    batch_size: int,
):
    """
    Read a source snapshot in bounded batches.

    Supported formats:
        CSV: logical record number and physical line range.
        XLSX: worksheet name and actual worksheet row.
        JSON: array position and configured record path.

    DataFrame indexes preserve the original source row numbers.
    """

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Source file not found or is not a regular file: {file_path}"
        )

    if file_path.stat().st_size == 0:
        raise ValueError("Source file is empty.")

    if batch_size <= 0:
        raise ValueError("batch_size must be positive.")

    file_format = file_path.suffix.lower().lstrip(".")
    supported_formats = _config_value(
        source_config,
        "supported_formats",
    )

    if file_format not in {"csv", "xlsx", "json"}:
        raise ValueError(f"Unsupported source format: {file_format}")

    if file_format not in supported_formats:
        raise ValueError(
            f"Unsupported format for source: {file_format}. "
            f"Supported formats: {supported_formats}."
        )

    if file_format == "csv":
        yield from _csv_batches(
            file_path,
            source_config,
            schema,
            batch_size,
        )

    elif file_format == "xlsx":
        yield from _xlsx_batches(
            file_path,
            source_config,
            schema,
            batch_size,
        )

    else:
        yield from _json_batches(
            file_path,
            source_config,
            batch_size,
        )


def read_source_file(file_path: Path) -> SourceFile:
    """
    Read a supported source file into a DataFrame.

    Retained for compatibility with existing callers and tests.
    New ingestion processing should use iter_source_batches().
    """

    file_path = Path(file_path)

    if not file_path.exists():
        raise FileNotFoundError(f"Source file not found: {file_path}")

    if not file_path.is_file():
        raise ValueError(f"Source path is not a file: {file_path}")

    file_format = file_path.suffix.lower().lstrip(".")

    if file_format not in {"csv", "xlsx", "json"}:
        raise ValueError(f"Unsupported file format: .{file_format}")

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