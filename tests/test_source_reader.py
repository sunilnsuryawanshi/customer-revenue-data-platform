
import hashlib
from pathlib import Path

import pandas as pd
import pytest

from config.schema_loader import load_schema
from ingestion.source_reader import (
    calculate_checksum,
    iter_source_batches,
    read_source_file,
)
from validation.validator import validate_dataframe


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

def test_csv_batches_handle_utf8_bom_in_header(tmp_path):
    file_path = tmp_path / "customers.csv"

    file_path.write_text(
        "\ufeffcustomerID,gender,tenure\n"
        "TEST-001,Male,12\n"
        "TEST-002,Female,24\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {
            "name": "customers",
            "version": 1,
        },
        "columns": [
            {
                "name": "customerID",
                "type": "string",
                "required": True,
            },
            {
                "name": "gender",
                "type": "string",
                "required": True,
            },
            {
                "name": "tenure",
                "type": "integer",
                "required": True,
            },
        ],
        "constraints": [],
    }

    batch = next(
        iter_source_batches(
            file_path=file_path,
            source_config=source_config,
            schema=schema,
            batch_size=100,
        )
    )

    assert "customerID" in batch.data.columns
    assert "\ufeffcustomerID" not in batch.data.columns

    result = validate_dataframe(batch.data, schema)

    assert result.rejected_row_indexes == []
    assert batch.row_count == 2



def test_csv_batches_without_bom(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender,tenure\n"
        "TEST-001,Male,12\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
            {"name": "tenure", "type": "integer", "required": True},
        ],
        "constraints": [],
    }

    batch = next(iter_source_batches(file_path, source_config, schema, 100))

    assert list(batch.data.columns) == ["customerID", "gender", "tenure"]
    assert batch.row_count == 1


def test_csv_batches_trim_header_whitespace(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        " customerID , gender , tenure \n"
        "TEST-001,Male,12\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
            {"name": "tenure", "type": "integer", "required": True},
        ],
        "constraints": [],
    }

    batch = next(iter_source_batches(file_path, source_config, schema, 100))

    assert list(batch.data.columns) == ["customerID", "gender", "tenure"]


def test_csv_batches_reject_duplicate_headers(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender, customerID \n"
        "TEST-001,Male,TEST-002\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="duplicate column headers"):
        next(iter_source_batches(file_path, source_config, schema, 100))


def test_csv_batches_preserve_extra_and_missing_values(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender,tenure\n"
        "TEST-001,Male,12,EXTRA\n"
        "TEST-002,Female\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
            {"name": "tenure", "type": "integer", "required": True},
        ],
        "constraints": [],
    }

    batch = next(iter_source_batches(file_path, source_config, schema, 100))

    assert batch.records[0]["__extra_column_1"] == "EXTRA"
    assert batch.records[1]["tenure"] is None
    assert batch.row_count == 2



def test_csv_batches_handle_quoted_delimiters(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        'customerID,description\n'
        'TEST-001,"Customer from India, Maharashtra"\n',
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "description", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batch = next(iter_source_batches(file_path, source_config, schema, 100))

    assert batch.records[0]["description"] == "Customer from India, Maharashtra"


def test_csv_batches_track_multiline_record_locations(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        'customerID,description\n'
        'TEST-001,"First line\nSecond line"\n'
        'TEST-002,"Single line"\n',
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "description", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 100))

    assert batches[0].source_row_numbers == [2, 3]
    assert batches[0].source_locations[0]["physical_line_start"] == 2
    assert batches[0].source_locations[0]["physical_line_end"] == 3
    assert batches[0].source_locations[1]["physical_line_start"] == 4
    assert batches[0].source_locations[1]["physical_line_end"] == 4


def test_csv_batches_without_header_use_schema_columns(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "TEST-001,Male,12\n"
        "TEST-002,Female,24\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": False,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
            {"name": "tenure", "type": "integer", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 100))

    assert list(batches[0].data.columns) == ["customerID", "gender", "tenure"]
    assert batches[0].source_row_numbers == [1, 2]
    assert batches[0].records[0]["customerID"] == "TEST-001"



def test_xlsx_batches_read_configured_worksheet(tmp_path):
    file_path = tmp_path / "customers.xlsx"

    with pd.ExcelWriter(file_path) as writer:
        pd.DataFrame({
            "customerID": ["WRONG-001"],
            "gender": ["Male"],
        }).to_excel(writer, sheet_name="Other", index=False)

        pd.DataFrame({
            "customerID": ["TEST-001", "TEST-002"],
            "gender": ["Male", "Female"],
        }).to_excel(writer, sheet_name="Customers", index=False)

    source_config = {
        "supported_formats": "xlsx",
        "has_header": True,
        "header_row": 1,
        "sheet_name": "Customers",
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 100))

    assert batches[0].records[0]["customerID"] == "TEST-001"
    assert batches[0].records[1]["customerID"] == "TEST-002"
    assert batches[0].source_locations[0]["sheet_name"] == "Customers"


def test_xlsx_batches_respect_configured_header_row(tmp_path):
    file_path = tmp_path / "customers.xlsx"

    pd.DataFrame([
        ["Customer Export", None],
        ["Generated by Data Platform", None],
        ["customerID", "gender"],
        ["TEST-001", "Male"],
    ]).to_excel(file_path, header=False, index=False)

    source_config = {
        "supported_formats": "xlsx",
        "has_header": True,
        "header_row": 3,
        "sheet_name": None,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 100))

    assert list(batches[0].data.columns) == ["customerID", "gender"]
    assert batches[0].source_row_numbers == [4]
    assert batches[0].records[0]["customerID"] == "TEST-001"


def test_xlsx_batches_reject_missing_configured_worksheet(tmp_path):
    file_path = tmp_path / "customers.xlsx"
    pd.DataFrame({
        "customerID": ["TEST-001"],
    }).to_excel(file_path, sheet_name="Customers", index=False)

    source_config = {
        "supported_formats": "xlsx",
        "has_header": True,
        "header_row": 1,
        "sheet_name": "MissingSheet",
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="Worksheet 'MissingSheet' was not found"):
        list(iter_source_batches(file_path, source_config, schema, 100))



def test_json_batches_read_root_array(tmp_path):
    file_path = tmp_path / "customers.json"
    file_path.write_text(
        '[{"customerID": "TEST-001", "gender": "Male"}, '
        '{"customerID": "TEST-002", "gender": "Female"}]',
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "json",
        "encoding": "utf-8",
        "record_path": None,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 1))

    assert len(batches) == 2
    assert batches[0].records[0]["customerID"] == "TEST-001"
    assert batches[1].records[0]["customerID"] == "TEST-002"
    assert batches[0].source_row_numbers == [1]
    assert batches[1].source_row_numbers == [2]


def test_json_batches_read_nested_record_path(tmp_path):
    file_path = tmp_path / "customers.json"
    file_path.write_text(
        '{"metadata": {"source": "crm"}, "data": {"customers": ['
        '{"customerID": "TEST-001", "gender": "Male"}, '
        '{"customerID": "TEST-002", "gender": "Female"}'
        ']}}',
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "json",
        "encoding": "utf-8",
        "record_path": "data.customers",
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 100))

    assert len(batches) == 1
    assert batches[0].row_count == 2
    assert batches[0].records[0]["customerID"] == "TEST-001"
    assert batches[0].source_locations[0]["record_path"] == "data.customers"


def test_json_batches_reject_invalid_record_path(tmp_path):
    file_path = tmp_path / "customers.json"
    file_path.write_text('{"data": []}', encoding="utf-8")

    source_config = {
        "supported_formats": "json",
        "encoding": "utf-8",
        "record_path": "missing.customers",
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="Unable to resolve JSON record_path"):
        list(iter_source_batches(file_path, source_config, schema, 100))


def test_json_batches_reject_non_object_records(tmp_path):
    file_path = tmp_path / "customers.json"
    file_path.write_text(
        '[{"customerID": "TEST-001"}, "invalid-record"]',
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "json",
        "encoding": "utf-8",
        "record_path": None,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="Every JSON source record must be an object"):
        list(iter_source_batches(file_path, source_config, schema, 100))



def test_csv_batches_reject_header_only_file(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="no data records"):
        list(iter_source_batches(file_path, source_config, schema, 100))


def test_csv_batches_respect_batch_size(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender\n"
        "TEST-001,Male\n"
        "TEST-002,Female\n"
        "TEST-003,Male\n"
        "TEST-004,Female\n"
        "TEST-005,Male\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    batches = list(iter_source_batches(file_path, source_config, schema, 2))

    assert [batch.row_count for batch in batches] == [2, 2, 1]
    assert [
        row_number
        for batch in batches
        for row_number in batch.source_row_numbers
    ] == [2, 3, 4, 5, 6]


def test_csv_batches_reject_invalid_delimiter(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender\nTEST-001,Male\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": "::",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="delimiter must be exactly one character"):
        list(iter_source_batches(file_path, source_config, schema, 100))



def test_csv_batches_reject_invalid_encoding(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_bytes(
        b"customerID,gender\nTEST-\xff,Male\n"
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="Unable to parse CSV source"):
        list(iter_source_batches(file_path, source_config, schema, 100))


def test_csv_batches_reject_malformed_quoted_record(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        'customerID,description\n'
        'TEST-001,"Unclosed quoted value\n',
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "description", "type": "string", "required": True},
        ],
        "constraints": [],
    }

    with pytest.raises(ValueError, match="Unable to parse CSV source"):
        list(iter_source_batches(file_path, source_config, schema, 100))




def test_reader_and_validator_handle_unexpected_columns_as_warning(tmp_path):
    file_path = tmp_path / "customers.csv"

    schema = load_schema(
        Path("config/schemas/telco_customer.yaml")
    )

    expected_columns = [
        column["name"] for column in schema["columns"]
    ]

    values = {
        "customerID": "TEST-001",
        "gender": "Male",
        "SeniorCitizen": "0",
        "Partner": "Yes",
        "Dependents": "No",
        "tenure": "12",
        "PhoneService": "Yes",
        "MultipleLines": "No",
        "InternetService": "DSL",
        "OnlineSecurity": "Yes",
        "OnlineBackup": "No",
        "DeviceProtection": "No",
        "TechSupport": "Yes",
        "StreamingTV": "No",
        "StreamingMovies": "No",
        "Contract": "Month-to-month",
        "PaperlessBilling": "Yes",
        "PaymentMethod": "Electronic check",
        "MonthlyCharges": "70.35",
        "TotalCharges": "844.20",
        "Churn": "No",
    }

    headers = expected_columns + ["region"]
    row = [values[column] for column in expected_columns] + ["West"]

    file_path.write_text(
        ",".join(headers) + "\n" + ",".join(row) + "\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    batch = next(
        iter_source_batches(file_path, source_config, schema, 100)
    )

    result = validate_dataframe(batch.data, schema)

    unexpected_issues = [
        issue for issue in result.issues
        if issue.rule == "unexpected_column"
    ]

    assert len(unexpected_issues) == 1
    assert unexpected_issues[0].column_name == "region"
    assert unexpected_issues[0].severity == "WARNING"
    assert result.rejected_row_indexes == []



def test_reader_and_validator_detect_missing_required_column(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "gender,tenure\n"
        "Male,12\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = load_schema(
        Path("config/schemas/telco_customer.yaml")
    )

    batch = next(iter_source_batches(file_path, source_config, schema, 100))
    result = validate_dataframe(batch.data, schema)

    missing_issues = [
        issue for issue in result.issues
        if issue.rule == "required_column"
        and issue.column_name == "customerID"
    ]

    assert len(missing_issues) == 1
    assert missing_issues[0].severity == "ERROR"
    assert result.rejected_row_indexes == [2]


def test_repeated_source_iteration_preserves_records_and_positions(tmp_path):
    file_path = tmp_path / "customers.csv"
    file_path.write_text(
        "customerID,gender,tenure\n"
        "TEST-001,Male,12\n"
        "TEST-002,Female,24\n"
        "TEST-003,Male,36\n",
        encoding="utf-8",
    )

    source_config = {
        "supported_formats": "csv",
        "encoding": "utf-8",
        "delimiter": ",",
        "has_header": True,
        "header_row": 1,
    }

    schema = {
        "dataset": {"name": "customers", "version": 1},
        "columns": [
            {"name": "customerID", "type": "string", "required": True},
            {"name": "gender", "type": "string", "required": True},
            {"name": "tenure", "type": "integer", "required": True},
        ],
        "constraints": [],
    }

    first_iteration = list(
        iter_source_batches(file_path, source_config, schema, 2)
    )
    second_iteration = list(
        iter_source_batches(file_path, source_config, schema, 2)
    )

    first_records = [
        record
        for batch in first_iteration
        for record in batch.records
    ]
    second_records = [
        record
        for batch in second_iteration
        for record in batch.records
    ]

    first_positions = [
        position
        for batch in first_iteration
        for position in batch.source_row_numbers
    ]
    second_positions = [
        position
        for batch in second_iteration
        for position in batch.source_row_numbers
    ]

    assert first_records == second_records
    assert first_positions == second_positions == [2, 3, 4]
    assert [batch.row_count for batch in first_iteration] == [2, 1]
    assert [batch.row_count for batch in second_iteration] == [2, 1]
