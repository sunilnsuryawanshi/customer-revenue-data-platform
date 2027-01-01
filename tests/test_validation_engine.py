
from copy import deepcopy

import pytest

from validation.engine import validate_batch
from validation.models import BronzeRecord


@pytest.fixture
def schema() -> dict:
    return {
        "dataset": {
            "name": "test_customers",
            "version": 1,
        },
        "settings": {
            "unexpected_columns": "warning",
        },
        "columns": [
            {
                "name": "customerID",
                "type": "string",
                "required": True,
                "severity": "error",
            },
            {
                "name": "MonthlyCharges",
                "type": "decimal",
                "required": True,
                "severity": "error",
                "min": 0,
                "max": 200,
            },
            {
                "name": "gender",
                "type": "string",
                "required": True,
                "severity": "error",
                "allowed_values": ["Male", "Female"],
            },
            {
                "name": "TotalCharges",
                "type": "decimal",
                "required": False,
                "allow_blank": True,
                "severity": "error",
                "min": 0,
            },
        ],
        "constraints": [
            {
                "name": "unique_customer_id",
                "type": "unique",
                "columns": ["customerID"],
                "severity": "error",
            },
            {
                "name": "unique_customer_gender",
                "type": "unique",
                "columns": ["customerID", "gender"],
                "severity": "warning",
            },
        ],
    }


@pytest.fixture
def valid_record() -> BronzeRecord:
    return BronzeRecord(
        record_id=1,
        raw_data={
            "customerID": "C001",
            "MonthlyCharges": 75.50,
            "gender": "Male",
            "TotalCharges": 1500.00,
        },
    )


def test_valid_record_is_accepted(schema, valid_record):
    result = validate_batch([valid_record], schema, {})

    assert len(result.record_results) == 1
    assert result.record_results[0].record_id == 1
    assert result.record_results[0].outcome == "ACCEPTED"
    assert result.record_results[0].issues == ()


def test_missing_required_value_is_detected(schema):
    record = BronzeRecord(
        record_id=2,
        raw_data={
            "MonthlyCharges": 75.50,
            "gender": "Male",
        },
    )

    result = validate_batch([record], schema, {})
    issues = result.record_results[0].issues

    assert result.record_results[0].outcome == "REJECTED"
    assert any(issue.rule == "required" for issue in issues)
    assert any(issue.column_name == "customerID" for issue in issues)


def test_optional_missing_value_is_accepted(schema):
    record = BronzeRecord(
        record_id=3,
        raw_data={
            "customerID": "C003",
            "MonthlyCharges": 75.50,
            "gender": "Male",
        },
    )

    result = validate_batch([record], schema, {})

    assert result.record_results[0].outcome == "ACCEPTED"
    assert not any(
        issue.column_name == "TotalCharges"
        for issue in result.record_results[0].issues
    )


def test_explicit_null_required_value_is_detected(schema):
    record = BronzeRecord(
        record_id=4,
        raw_data={
            "customerID": None,
            "MonthlyCharges": 75.50,
            "gender": "Male",
        },
    )

    result = validate_batch([record], schema, {})

    assert result.record_results[0].outcome == "REJECTED"
    assert result.record_results[0].issues[0].rule == "required"


def test_blank_value_is_rejected_when_not_allowed(schema):
    record = BronzeRecord(
        record_id=5,
        raw_data={
            "customerID": "   ",
            "MonthlyCharges": 75.50,
            "gender": "Male",
        },
    )

    result = validate_batch([record], schema, {})

    assert result.record_results[0].outcome == "REJECTED"
    assert any(
        issue.rule == "blank"
        for issue in result.record_results[0].issues
    )


def test_configured_blank_value_is_allowed(schema):
    record = BronzeRecord(
        record_id=6,
        raw_data={
            "customerID": "C006",
            "MonthlyCharges": 75.50,
            "gender": "Male",
            "TotalCharges": "",
        },
    )

    result = validate_batch([record], schema, {})

    assert result.record_results[0].outcome == "ACCEPTED"


def test_invalid_type_generates_type_issue(schema):
    record = BronzeRecord(
        record_id=7,
        raw_data={
            "customerID": "C007",
            "MonthlyCharges": "invalid",
            "gender": "Male",
        },
    )

    result = validate_batch([record], schema, {})
    issues = result.record_results[0].issues

    assert result.record_results[0].outcome == "REJECTED"
    assert any(issue.rule == "type" for issue in issues)
    assert not any(issue.rule == "range" for issue in issues)


def test_numeric_range_violation_is_detected(schema):
    record = BronzeRecord(
        record_id=8,
        raw_data={
            "customerID": "C008",
            "MonthlyCharges": -10,
            "gender": "Male",
        },
    )

    result = validate_batch([record], schema, {})
    issues = result.record_results[0].issues

    assert result.record_results[0].outcome == "REJECTED"
    assert any(issue.rule == "range" for issue in issues)


def test_allowed_value_violation_is_detected(schema):
    record = BronzeRecord(
        record_id=9,
        raw_data={
            "customerID": "C009",
            "MonthlyCharges": 75.50,
            "gender": "Other",
        },
    )

    result = validate_batch([record], schema, {})
    issues = result.record_results[0].issues

    assert result.record_results[0].outcome == "REJECTED"
    assert any(issue.rule == "allowed_values" for issue in issues)


def test_independent_findings_are_collected(schema):
    record = BronzeRecord(
        record_id=10,
        raw_data={
            "customerID": "C010",
            "MonthlyCharges": 250,
            "gender": "Other",
        },
    )

    result = validate_batch([record], schema, {})
    issues = result.record_results[0].issues

    assert result.record_results[0].outcome == "REJECTED"
    assert {issue.rule for issue in issues} == {
        "range",
        "allowed_values",
    }


def test_warning_does_not_reject_record(schema, valid_record):
    warning_schema = deepcopy(schema)
    warning_schema["columns"][1]["severity"] = "warning"

    record = BronzeRecord(
        record_id=11,
        raw_data={
            **valid_record.raw_data,
            "MonthlyCharges": -10,
        },
    )

    result = validate_batch([record], warning_schema, {})

    assert result.record_results[0].outcome == "ACCEPTED"
    assert result.record_results[0].issues[0].severity == "WARNING"


def test_info_does_not_reject_record(schema, valid_record):
    info_schema = deepcopy(schema)
    info_schema["columns"][1]["severity"] = "info"

    record = BronzeRecord(
        record_id=12,
        raw_data={
            **valid_record.raw_data,
            "MonthlyCharges": -10,
        },
    )

    result = validate_batch([record], info_schema, {})

    assert result.record_results[0].outcome == "ACCEPTED"
    assert result.record_results[0].issues[0].severity == "INFO"


def test_duplicate_uniqueness_finding_rejects_record(
    schema,
    valid_record,
):
    result = validate_batch(
        [valid_record],
        schema,
        {1: ["unique_customer_id"]},
    )

    record_result = result.record_results[0]

    assert record_result.outcome == "REJECTED"
    assert any(
        issue.rule == "unique_customer_id"
        and issue.column_name == "customerID"
        and issue.value == "C001"
        for issue in record_result.issues
    )


def test_composite_uniqueness_finding_preserves_key(
    schema,
    valid_record,
):
    result = validate_batch(
        [valid_record],
        schema,
        {1: ["unique_customer_gender"]},
    )

    issue = result.record_results[0].issues[0]

    assert issue.rule == "unique_customer_gender"
    assert issue.column_name is None
    assert issue.value == {
        "customerID": "C001",
        "gender": "Male",
    }
    assert issue.severity == "WARNING"
    assert result.record_results[0].outcome == "ACCEPTED"


def test_unknown_uniqueness_constraint_raises_error(
    schema,
    valid_record,
):
    with pytest.raises(ValueError, match="Unknown uniqueness constraint"):
        validate_batch(
            [valid_record],
            schema,
            {1: ["unknown_constraint"]},
        )


def test_unexpected_column_generates_dataset_issue(schema):
    record = BronzeRecord(
        record_id=13,
        raw_data={
            "customerID": "C013",
            "MonthlyCharges": 75.50,
            "gender": "Male",
            "ExtraField": "unexpected",
        },
    )

    result = validate_batch([record], schema, {})

    assert len(result.dataset_issues) == 1

    issue = result.dataset_issues[0]

    assert issue.rule == "unexpected_column"
    assert issue.record_id is None
    assert issue.column_name is None
    assert issue.value == "ExtraField"
    assert issue.severity == "WARNING"


def test_unexpected_columns_are_deduplicated_within_batch(schema):
    records = [
        BronzeRecord(
            record_id=14,
            raw_data={
                "customerID": "C014",
                "MonthlyCharges": 75.50,
                "gender": "Male",
                "ExtraField": "A",
            },
        ),
        BronzeRecord(
            record_id=15,
            raw_data={
                "customerID": "C015",
                "MonthlyCharges": 80.00,
                "gender": "Female",
                "ExtraField": "B",
            },
        ),
    ]

    result = validate_batch(records, schema, {})

    assert len(result.dataset_issues) == 1
    assert result.dataset_issues[0].value == "ExtraField"


def test_original_bronze_record_is_not_modified(schema, valid_record):
    original_data = deepcopy(valid_record.raw_data)

    validate_batch([valid_record], schema, {})

    assert valid_record.raw_data == original_data


def test_empty_batch_returns_empty_result(schema):
    result = validate_batch([], schema, {})

    assert result.records_evaluated == 0
    assert result.records_accepted == 0
    assert result.records_rejected == 0
    assert result.record_results == []
    assert result.dataset_issues == []


def test_invalid_records_argument_raises_error(schema):
    with pytest.raises(TypeError):
        validate_batch("invalid", schema, {})
