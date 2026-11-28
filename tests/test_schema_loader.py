
from pathlib import Path

import pytest
import yaml

from config.schema_loader import load_schema


SCHEMA_PATH = Path("config/schemas/telco_customer.yaml")


def test_load_valid_schema():
    schema = load_schema(SCHEMA_PATH)

    assert schema["dataset"]["name"] == "telco_customer"
    assert schema["dataset"]["version"] == 1
    assert len(schema["columns"]) == 21


def test_missing_schema_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_schema(tmp_path / "missing.yaml")


def test_unsupported_file_format(tmp_path):
    file_path = tmp_path / "schema.json"
    file_path.write_text("{}", encoding="utf-8")

    with pytest.raises(ValueError, match="must be a YAML file"):
        load_schema(file_path)


def test_malformed_yaml(tmp_path):
    file_path = tmp_path / "invalid.yaml"
    file_path.write_text("dataset: [invalid", encoding="utf-8")

    with pytest.raises(ValueError, match="Invalid YAML"):
        load_schema(file_path)


def test_missing_required_section(tmp_path):
    schema = {
        "dataset": {"name": "test", "version": 1},
        "columns": [],
    }

    with pytest.raises(ValueError, match="Missing required schema sections"):
        load_schema_from_config(tmp_path, schema)


def test_duplicate_column_definition(tmp_path):
    schema = valid_schema()

    schema["columns"].append(schema["columns"][0].copy())

    with pytest.raises(ValueError, match="Duplicate column"):
        load_schema_from_config(tmp_path, schema)


def test_unsupported_data_type(tmp_path):
    schema = valid_schema()
    schema["columns"][0]["type"] = "unsupported"

    with pytest.raises(ValueError, match="Unsupported data type"):
        load_schema_from_config(tmp_path, schema)


def test_constraint_references_unknown_column(tmp_path):
    schema = valid_schema()
    schema["constraints"][0]["columns"] = ["unknown_column"]

    with pytest.raises(ValueError, match="unknown columns"):
        load_schema_from_config(tmp_path, schema)


def test_invalid_severity(tmp_path):
    schema = valid_schema()
    schema["columns"][0]["severity"] = "critical"

    with pytest.raises(ValueError, match="Invalid severity"):
        load_schema_from_config(tmp_path, schema)


def valid_schema():
    return {
        "dataset": {
            "name": "test_dataset",
            "version": 1,
        },
        "columns": [
            {
                "name": "customer_id",
                "type": "string",
                "required": True,
                "severity": "error",
            }
        ],
        "constraints": [
            {
                "name": "unique_customer_id",
                "type": "unique",
                "columns": ["customer_id"],
                "severity": "error",
            }
        ],
    }


def load_schema_from_config(tmp_path, schema):
    file_path = tmp_path / "schema.yaml"
    file_path.write_text(
        yaml.safe_dump(schema),
        encoding="utf-8",
    )

    return load_schema(file_path)

def test_allow_blank_setting_is_loaded():
    schema = load_schema(SCHEMA_PATH)

    total_charges = next(
        column
        for column in schema["columns"]
        if column["name"] == "TotalCharges"
    )

    assert total_charges["allow_blank"] is True


def test_invalid_allow_blank_setting(tmp_path):
    schema = valid_schema()
    schema["columns"][0]["allow_blank"] = "yes"

    with pytest.raises(ValueError, match="allow_blank"):
        load_schema_from_config(tmp_path, schema)
