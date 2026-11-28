
import pandas as pd

from validation.models import ValidationIssue, ValidationResult


def test_validation_issue_creation():
    issue = ValidationIssue(
        row_index=2,
        column_name="tenure",
        rule="data_type",
        severity="ERROR",
        message="Expected an integer.",
        value="invalid",
    )

    assert issue.row_index == 2
    assert issue.column_name == "tenure"
    assert issue.severity == "ERROR"
    assert issue.value == "invalid"


def test_validation_result_counts():
    valid_data = pd.DataFrame({"customerID": ["C001", "C002"]})
    rejected_data = pd.DataFrame({"customerID": ["C003"]})

    result = ValidationResult(
        valid_data=valid_data,
        rejected_data=rejected_data,
        issues=[
            ValidationIssue(
                row_index=2,
                column_name="tenure",
                rule="data_type",
                severity="ERROR",
                message="Invalid integer.",
            ),
            ValidationIssue(
                row_index=3,
                column_name="gender",
                rule="allowed_values",
                severity="WARNING",
                message="Unexpected value.",
            ),
            ValidationIssue(
                row_index=None,
                column_name=None,
                rule="dataset",
                severity="INFO",
                message="Validation completed.",
            ),
        ],
        schema_name="telco_customer",
        schema_version=1,
    )

    assert result.total_rows == 3
    assert result.valid_rows == 2
    assert result.rejected_rows == 1
    assert result.error_count == 1
    assert result.warning_count == 1
    assert result.info_count == 1


def test_validation_result_without_issues():
    result = ValidationResult(
        valid_data=pd.DataFrame({"customerID": ["C001"]}),
        rejected_data=pd.DataFrame(),
    )

    assert result.total_rows == 1
    assert result.error_count == 0
    assert result.warning_count == 0
    assert result.info_count == 0


def test_validation_issue_is_immutable():
    issue = ValidationIssue(
        row_index=0,
        column_name="customerID",
        rule="required",
        severity="ERROR",
        message="Customer ID is missing.",
    )

    try:
        issue.severity = "WARNING"
        assert False, "Expected immutable ValidationIssue."
    except AttributeError:
        pass
