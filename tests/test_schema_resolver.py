
import hashlib
from pathlib import Path

import pytest
import yaml

from config.schema_resolver import resolve_schema


def valid_schema(
    name: str = "test_dataset",
    version: int = 1,
) -> dict:
    return {
        "dataset": {
            "name": name,
            "version": version,
        },
        "columns": [
            {
                "name": "customer_id",
                "type": "string",
                "required": True,
            }
        ],
        "constraints": [
            {
                "name": "unique_customer_id",
                "type": "unique",
                "columns": ["customer_id"],
            }
        ],
    }


def write_schema(
    directory: Path,
    schema_name: str,
    schema: dict,
) -> Path:
    directory.mkdir(parents=True, exist_ok=True)

    schema_path = directory / f"{schema_name}.yaml"
    schema_path.write_text(
        yaml.safe_dump(schema),
        encoding="utf-8",
    )

    return schema_path


def test_resolve_valid_schema(tmp_path):
    schema = valid_schema()
    schema_path = write_schema(tmp_path, "test_dataset", schema)

    resolved = resolve_schema(
        schema_name="test_dataset",
        expected_version=1,
        schema_directory=tmp_path,
    )

    assert resolved.name == "test_dataset"
    assert resolved.version == 1
    assert resolved.path == schema_path
    assert resolved.schema == schema


def test_resolver_calculates_correct_checksum(tmp_path):
    schema_path = write_schema(
        tmp_path,
        "test_dataset",
        valid_schema(),
    )

    expected_checksum = hashlib.sha256(
        schema_path.read_bytes()
    ).hexdigest()

    resolved = resolve_schema(
        schema_name="test_dataset",
        expected_version=1,
        schema_directory=tmp_path,
    )

    assert resolved.checksum == expected_checksum


def test_resolver_rejects_invalid_schema_name(tmp_path):
    with pytest.raises(ValueError, match="Invalid registered schema name"):
        resolve_schema(
            schema_name="../test_dataset",
            expected_version=1,
            schema_directory=tmp_path,
        )


def test_resolver_rejects_invalid_expected_version(tmp_path):
    with pytest.raises(
        ValueError,
        match="positive integer",
    ):
        resolve_schema(
            schema_name="test_dataset",
            expected_version=0,
            schema_directory=tmp_path,
        )


def test_resolver_rejects_schema_name_mismatch(tmp_path):
    write_schema(
        tmp_path,
        "test_dataset",
        valid_schema(name="another_dataset"),
    )

    with pytest.raises(
        ValueError,
        match="schema name does not match",
    ):
        resolve_schema(
            schema_name="test_dataset",
            expected_version=1,
            schema_directory=tmp_path,
        )


def test_resolver_rejects_schema_version_mismatch(tmp_path):
    write_schema(
        tmp_path,
        "test_dataset",
        valid_schema(version=2),
    )

    with pytest.raises(
        ValueError,
        match="schema version does not match",
    ):
        resolve_schema(
            schema_name="test_dataset",
            expected_version=1,
            schema_directory=tmp_path,
        )


def test_resolver_rejects_missing_schema_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        resolve_schema(
            schema_name="test_dataset",
            expected_version=1,
            schema_directory=tmp_path,
        )


def test_resolver_rejects_boolean_expected_version(tmp_path):
    with pytest.raises(
        ValueError,
        match="positive integer",
    ):
        resolve_schema(
            schema_name="test_dataset",
            expected_version=True,
            schema_directory=tmp_path,
        )
