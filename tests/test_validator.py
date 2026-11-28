
import pytest

import pandas as pd

from validation.rules import is_valid_type
from validation.rules import is_allowed_value, is_within_range
from validation.rules import find_duplicate_values
from validation.rules import find_duplicate_values
from validation.validator import validate_dataframe
from validation.validator import _validate_column
from validation.validator import _validate_unique_constraint


def test_unique_constraint_rejects_all_duplicate_occurrences():
    data = pd.DataFrame({
        "customerID": ["C001", "C002", "C001", "C003", "C002"],
    })

    constraint = {
        "name": "unique_customer_id",
        "type": "unique",
        "columns": ["customerID"],
        "severity": "error",
    }

    issues, error_positions = _validate_unique_constraint(
        data,
        constraint,
    )

    assert len(issues) == 4
    assert error_positions == [0, 1, 2, 4]
    assert all(issue.rule == "unique" for issue in issues)


def test_unique_constraint_accepts_unique_values():
    data = pd.DataFrame({
        "customerID": ["C001", "C002", "C003"],
    })

    constraint = {
        "name": "unique_customer_id",
        "type": "unique",
        "columns": ["customerID"],
        "severity": "error",
    }

    issues, error_positions = _validate_unique_constraint(
        data,
        constraint,
    )

    assert issues == []
    assert error_positions == []


def test_unique_constraint_supports_composite_columns():
    data = pd.DataFrame({
        "customerID": ["C001", "C001", "C002"],
        "warehouseID": ["W01", "W01", "W01"],
    })

    constraint = {
        "name": "unique_customer_warehouse",
        "type": "unique",
        "columns": ["customerID", "warehouseID"],
        "severity": "error",
    }

    issues, error_positions = _validate_unique_constraint(
        data,
        constraint,
    )

    assert len(issues) == 2
    assert error_positions == [0, 1]


def test_unique_constraint_warning_does_not_reject_rows():
    data = pd.DataFrame({
        "customerID": ["C001", "C001"],
    })

    constraint = {
        "name": "unique_customer_id",
        "type": "unique",
        "columns": ["customerID"],
        "severity": "warning",
    }

    issues, error_positions = _validate_unique_constraint(
        data,
        constraint,
    )

    assert len(issues) == 2
    assert all(issue.severity == "WARNING" for issue in issues)
    assert error_positions == []


def test_unique_constraint_ignores_missing_columns():
    data = pd.DataFrame({
        "customerID": ["C001", "C002"],
    })

    constraint = {
        "name": "unique_customer_warehouse",
        "type": "unique",
        "columns": ["customerID", "warehouseID"],
        "severity": "error",
    }

    issues, error_positions = _validate_unique_constraint(
        data,
        constraint,
    )

    assert issues == []
    assert error_positions == []

def test_column_validation_accepts_valid_values():
    data = pd.DataFrame({"tenure": ["12", "24", "36"]})

    config = {
        "name": "tenure",
        "type": "integer",
        "required": True,
        "min": 0,
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert issues == []
    assert error_positions == []


def test_column_validation_detects_invalid_type():
    data = pd.DataFrame({"tenure": ["12", "invalid", "36"]})

    config = {
        "name": "tenure",
        "type": "integer",
        "required": True,
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert len(issues) == 1
    assert issues[0].rule == "data_type"
    assert error_positions == [1]


def test_column_validation_detects_missing_required_value():
    data = pd.DataFrame({"customerID": ["C001", None, "C003"]})

    config = {
        "name": "customerID",
        "type": "string",
        "required": True,
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert len(issues) == 1
    assert issues[0].rule == "required_value"
    assert error_positions == [1]


def test_column_validation_rejects_blank_values():
    data = pd.DataFrame({"customerID": ["C001", "", "C003"]})

    config = {
        "name": "customerID",
        "type": "string",
        "required": True,
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert len(issues) == 1
    assert issues[0].rule == "blank_value"
    assert error_positions == [1]


def test_column_validation_allows_configured_blanks():
    data = pd.DataFrame({"TotalCharges": ["100.50", "", "250.00"]})

    config = {
        "name": "TotalCharges",
        "type": "decimal",
        "required": False,
        "allow_blank": True,
        "min": 0,
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert issues == []
    assert error_positions == []


def test_column_validation_detects_disallowed_values():
    data = pd.DataFrame({"gender": ["Male", "Other", "Female"]})

    config = {
        "name": "gender",
        "type": "string",
        "required": True,
        "allowed_values": ["Male", "Female"],
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert len(issues) == 1
    assert issues[0].rule == "allowed_values"
    assert error_positions == [1]


def test_column_validation_detects_numeric_range_violation():
    data = pd.DataFrame({"MonthlyCharges": ["50", "-10", "100"]})

    config = {
        "name": "MonthlyCharges",
        "type": "decimal",
        "required": True,
        "min": 0,
        "severity": "error",
    }

    issues, error_positions = _validate_column(data, config)

    assert len(issues) == 1
    assert issues[0].rule == "numeric_range"
    assert error_positions == [1]


def test_warning_does_not_reject_records():
    data = pd.DataFrame({"gender": ["Male", "Other"]})

    config = {
        "name": "gender",
        "type": "string",
        "required": True,
        "allowed_values": ["Male", "Female"],
        "severity": "warning",
    }

    issues, error_positions = _validate_column(data, config)

    assert len(issues) == 1
    assert issues[0].severity == "WARNING"
    assert error_positions == []


@pytest.mark.parametrize(
    "value, expected_type, expected",
    [
        ("25", "integer", True),
        ("0", "integer", True),
        ("25.5", "integer", False),
        ("abc", "integer", False),
        (True, "integer", False),
        ("25.5", "decimal", True),
        ("0", "decimal", True),
        ("abc", "decimal", False),
        ("NaN", "decimal", False),
        ("true", "boolean", True),
        ("FALSE", "boolean", True),
        ("yes", "boolean", False),
        ("2026-11-28", "datetime", True),
        ("invalid-date", "datetime", False),
        ("Customer A", "string", True),
        (123, "string", False),
        ("25", "unsupported", False),
    ],
)
def test_is_valid_type(value, expected_type, expected):
    assert is_valid_type(value, expected_type) is expected


@pytest.mark.parametrize(
    "value, allowed_values, expected",
    [
        ("Male", ["Male", "Female"], True),
        ("Female", ["Male", "Female"], True),
        ("Other", ["Male", "Female"], False),
        ("Yes", ["Yes", "No"], True),
        ("No", ["Yes", "No"], True),
        ("", ["Yes", "No"], False),
    ],
)
def test_is_allowed_value(value, allowed_values, expected):
    assert is_allowed_value(value, allowed_values) is expected


@pytest.mark.parametrize(
    "value, minimum, maximum, expected",
    [
        ("50", 0, 100, True),
        ("0", 0, 100, True),
        ("100", 0, 100, True),
        ("-5", 0, 100, False),
        ("105", 0, 100, False),
        ("invalid", 0, 100, False),
        ("50", None, 100, True),
        ("50", 0, None, True),
        ("50", None, None, True),
        ("NaN", 0, 100, False),
    ],
)
def test_is_within_range(value, minimum, maximum, expected):
    assert is_within_range(value, minimum, maximum) is expected

def test_find_all_duplicate_occurrences():
    series = pd.Series([
        "C001", "C002", "C001", "C003", "C002", "C004"
    ])

    result = find_duplicate_values(series)

    assert result.tolist() == [
        True, True, True, False, True, False
    ]


def test_find_duplicates_excludes_missing_values():
    series = pd.Series([
        "C001", None, "C001", "C002", None
    ])

    result = find_duplicate_values(series)

    assert result.tolist() == [
        True, False, True, False, False
    ]


def test_find_duplicates_excludes_blank_values():
    series = pd.Series([
        "C001", "", "C001", "   ", "C002"
    ])

    result = find_duplicate_values(series)

    assert result.tolist() == [
        True, False, True, False, False
    ]


def test_find_duplicates_with_no_duplicates():
    series = pd.Series(["C001", "C002", "C003"])

    result = find_duplicate_values(series)

    assert result.tolist() == [False, False, False]


def test_find_duplicates_preserves_original_index():
    series = pd.Series(
        ["C001", "C002", "C001"],
        index=[10, 20, 30],
    )

    result = find_duplicate_values(series)

    assert result.index.tolist() == [10, 20, 30]
    assert result.tolist() == [True, False, True]

def structural_test_schema():
    return {
        "dataset": {
            "name": "test_dataset",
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
                "name": "gender",
                "type": "string",
                "required": True,
                "severity": "error",
            },
        ],
        "constraints": [],
    }


def test_valid_dataframe_structure():
    data = pd.DataFrame({
        "customerID": ["C001", "C002"],
        "gender": ["Male", "Female"],
    })

    result = validate_dataframe(data, structural_test_schema())

    assert result.valid_rows == 2
    assert result.rejected_rows == 0
    assert len(result.issues) == 0


def test_missing_required_column():
    data = pd.DataFrame({
        "customerID": ["C001", "C002"],
    })

    result = validate_dataframe(data, structural_test_schema())

    assert result.valid_rows == 0
    assert result.rejected_rows == 2
    assert len(result.issues) == 2
    assert result.issues[0].rule == "required_column"


def test_unexpected_column_generates_warning():
    data = pd.DataFrame({
        "customerID": ["C001"],
        "gender": ["Male"],
        "extra_field": ["unexpected"],
    })

    result = validate_dataframe(data, structural_test_schema())

    assert result.valid_rows == 1
    assert result.rejected_rows == 0
    assert result.warning_count == 1
    assert result.issues[0].column_name == "extra_field"


def test_missing_required_column_preserves_indexes():
    data = pd.DataFrame(
        {"customerID": ["C001", "C002", "C003"]},
        index=[10, 20, 30],
    )

    result = validate_dataframe(data, structural_test_schema())

    assert result.rejected_row_indexes == [10, 20, 30]
    assert result.rejected_data.index.tolist() == [10, 20, 30]


def test_input_dataframe_is_not_modified():
    data = pd.DataFrame({
        "customerID": ["C001"],
        "gender": ["Male"],
    })

    original = data.copy(deep=True)

    validate_dataframe(data, structural_test_schema())

    pd.testing.assert_frame_equal(data, original)


