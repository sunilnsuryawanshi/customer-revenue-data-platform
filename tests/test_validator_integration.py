
import pandas as pd

from validation.validator import validate_dataframe


def build_test_schema():
    return {
        "dataset": {
            "name": "test_customers",
            "version": 1,
            "description": "Integration test schema",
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
                "name": "tenure",
                "type": "integer",
                "required": True,
                "min": 0,
                "severity": "error",
            },
        ],
        "constraints": [
            {
                "name": "unique_customer_id",
                "type": "unique",
                "columns": ["customerID"],
                "severity": "error",
            }
        ],
    }


def test_valid_dataframe_passes_all_validation_rules():
    data = pd.DataFrame({
        "customerID": ["C001", "C002", "C003"],
        "tenure": ["12", "24", "36"],
    })

    result = validate_dataframe(data, build_test_schema())

    assert result.total_rows == 3
    assert result.valid_rows == 3
    assert result.rejected_rows == 0
    assert result.error_count == 0


def test_duplicate_customer_ids_are_rejected():
    data = pd.DataFrame({
        "customerID": ["C001", "C001", "C002"],
        "tenure": ["12", "24", "36"],
    })

    result = validate_dataframe(data, build_test_schema())

    assert result.total_rows == 3
    assert result.valid_rows == 1
    assert result.rejected_rows == 2
    assert result.rejected_row_indexes == [0, 1]


def test_invalid_column_value_is_quarantined():
    data = pd.DataFrame(
        {
            "customerID": ["C001", "C002"],
            "tenure": ["12", "invalid"],
        },
        index=[10, 20],
    )

    result = validate_dataframe(data, build_test_schema())

    assert result.valid_rows == 1
    assert result.rejected_rows == 1
    assert result.valid_data.index.tolist() == [10]
    assert result.rejected_data.index.tolist() == [20]


def test_unexpected_column_generates_warning_without_rejection():
    data = pd.DataFrame({
        "customerID": ["C001", "C002"],
        "tenure": ["12", "24"],
        "extra_field": ["A", "B"],
    })

    result = validate_dataframe(data, build_test_schema())

    assert result.valid_rows == 2
    assert result.rejected_rows == 0
    assert result.error_count == 0
    assert result.warning_count == 1
