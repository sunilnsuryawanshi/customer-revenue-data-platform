
import hashlib

import pandas as pd
import pytest

from ingestion.source_reader import (
    calculate_checksum,
    read_source_file,
)


def test_read_csv(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customer_id,tenure\n001,12\n002,\n",
        encoding="utf-8",
    )

    result = read_source_file(file_path)

    assert result.file_name == "customers.csv"
    assert result.file_format == "csv"
    assert result.row_count == 2
    assert result.column_count == 2
    assert result.data.loc[0, "customer_id"] == "001"
    assert result.data.loc[1, "tenure"] == ""


def test_read_excel(tmp_path):
    file_path = tmp_path / "customers.xlsx"

    expected = pd.DataFrame({
        "customer_id": ["001", "002"],
        "tenure": ["12", "24"],
    })
    expected.to_excel(file_path, index=False)

    result = read_source_file(file_path)

    assert result.file_format == "xlsx"
    assert result.row_count == 2
    assert result.column_count == 2
    assert result.data.loc[0, "customer_id"] == "001"


def test_read_json(tmp_path):
    file_path = tmp_path / "customers.json"
    file_path.write_text(
        '[{"customer_id": "001", "tenure": 12}, '
        '{"customer_id": "002", "tenure": 24}]',
        encoding="utf-8",
    )

    result = read_source_file(file_path)

    assert result.file_format == "json"
    assert result.row_count == 2
    assert result.column_count == 2


def test_missing_file_raises_error(tmp_path):
    file_path = tmp_path / "missing.csv"

    with pytest.raises(FileNotFoundError):
        read_source_file(file_path)


def test_unsupported_format_raises_error(tmp_path):
    file_path = tmp_path / "customers.txt"
    file_path.write_text("sample", encoding="utf-8")

    with pytest.raises(ValueError, match="Unsupported file format"):
        read_source_file(file_path)


def test_empty_file_raises_error(tmp_path):
    file_path = tmp_path / "empty.csv"
    file_path.touch()

    with pytest.raises(ValueError, match="empty"):
        read_source_file(file_path)


def test_malformed_json_raises_error(tmp_path):
    file_path = tmp_path / "invalid.json"
    file_path.write_text("{invalid json}", encoding="utf-8")

    with pytest.raises(ValueError, match="Unable to parse JSON"):
        read_source_file(file_path)


def test_checksum_matches_sha256(tmp_path):
    file_path = tmp_path / "sample.csv"
    content = b"id,name\n1,Alice\n"
    file_path.write_bytes(content)

    expected_checksum = hashlib.sha256(content).hexdigest()

    assert calculate_checksum(file_path) == expected_checksum


def test_checksum_changes_when_file_changes(tmp_path):
    file_path = tmp_path / "sample.csv"

    file_path.write_text("id\n1\n", encoding="utf-8")
    first_checksum = calculate_checksum(file_path)

    file_path.write_text("id\n2\n", encoding="utf-8")
    second_checksum = calculate_checksum(file_path)

    assert first_checksum != second_checksum
