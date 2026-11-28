
from typing import Any

import pandas as pd

from config.schema_loader import validate_schema_config
from validation.models import ValidationIssue, ValidationResult
from validation.rules import (
    find_duplicate_values,
    is_allowed_value,
    is_blank,
    is_missing,
    is_valid_type,
    is_within_range,
)



def _validate_column(
    data: pd.DataFrame,
    column_config: dict[str, Any],
) -> tuple[list[ValidationIssue], list[int]]:
    """
    Validate values in one column against its schema configuration.

    Returns validation issues and positional indexes of rows
    containing ERROR-level issues.
    """

    column_name = column_config["name"]

    if column_name not in data.columns:
        return [], []

    severity = column_config.get("severity", "error").upper()
    issues = []
    error_positions = []

    for position, (row_index, value) in enumerate(
        data[column_name].items()
    ):
        issue = None

        # 1. Check genuinely missing values.
        if is_missing(value):
            if column_config["required"]:
                issue = ValidationIssue(
                    row_index=row_index,
                    column_name=column_name,
                    rule="required_value",
                    severity=severity,
                    message=f"Required value '{column_name}' is missing.",
                    value=value,
                )

        # 2. Check blank strings.
        elif is_blank(value):
            if not column_config.get("allow_blank", False):
                issue = ValidationIssue(
                    row_index=row_index,
                    column_name=column_name,
                    rule="blank_value",
                    severity=severity,
                    message=f"Blank value is not allowed for '{column_name}'.",
                    value=value,
                )

        # 3. Validate data type.
        elif not is_valid_type(value, column_config["type"]):
            issue = ValidationIssue(
                row_index=row_index,
                column_name=column_name,
                rule="data_type",
                severity=severity,
                message=(
                    f"Expected {column_config['type']} "
                    f"for column '{column_name}'."
                ),
                value=value,
            )

        # 4. Validate allowed values.
        elif "allowed_values" in column_config:
            allowed_values = column_config["allowed_values"]

            is_allowed = (
                is_allowed_value(value, allowed_values)
                or any(
                    str(value).strip() == str(allowed).strip()
                    for allowed in allowed_values
                )
            )

            if not is_allowed:
                issue = ValidationIssue(
                    row_index=row_index,
                    column_name=column_name,
                    rule="allowed_values",
                    severity=severity,
                    message=(
                        f"Value '{value}' is not allowed for "
                        f"column '{column_name}'."
                    ),
                    value=value,
                )

        # 5. Validate numeric range.
        if (
            issue is None
            and not is_missing(value)
            and not is_blank(value)
            and ("min" in column_config or "max" in column_config)
            and not is_within_range(
                value,
                minimum=column_config.get("min"),
                maximum=column_config.get("max"),
            )
        ):
            issue = ValidationIssue(
                row_index=row_index,
                column_name=column_name,
                rule="numeric_range",
                severity=severity,
                message=(
                    f"Value '{value}' is outside the permitted range "
                    f"for column '{column_name}'."
                ),
                value=value,
            )

        if issue is not None:
            issues.append(issue)

            if severity == "ERROR":
                error_positions.append(position)

    return issues, error_positions


def _validate_unique_constraint(
    data: pd.DataFrame,
    constraint: dict[str, Any],
) -> tuple[list[ValidationIssue], list[int]]:
    """Validate dataset-level uniqueness constraints."""

    columns = constraint["columns"]
    severity = constraint.get("severity", "error").upper()

    missing_columns = [
        column for column in columns
        if column not in data.columns
    ]

    if missing_columns:
        return [], []

    duplicate_mask = data.duplicated(
        subset=columns,
        keep=False,
    )

    issues = []
    error_positions = []

    for position in range(len(data)):
        if duplicate_mask.iloc[position]:
            row_index = data.index[position]

            issues.append(
                ValidationIssue(
                    row_index=row_index,
                    column_name=", ".join(columns),
                    rule="unique",
                    severity=severity,
                    message=(
                        f"Duplicate combination found for "
                        f"columns: {', '.join(columns)}."
                    ),
                    value={
                        column: data.iloc[position][column]
                        for column in columns
                    },
                )
            )

            if severity == "ERROR":
                error_positions.append(position)

    return issues, error_positions


def validate_dataframe(
    data: pd.DataFrame,
    schema: dict[str, Any],
) -> ValidationResult:
    """
    Validate DataFrame structure against a dataset schema.

    Currently checks required and unexpected columns.
    """

    if not isinstance(data, pd.DataFrame):
        raise TypeError("Input must be a pandas DataFrame.")

    validate_schema_config(schema)

    issues = []
    row_has_error = [False] * len(data)

    expected_columns = {
        column["name"]
        for column in schema["columns"]
    }

    # Check required columns.
    for column in schema["columns"]:
        column_name = column["name"]

        if column_name not in data.columns and column["required"]:
            severity = column.get("severity", "error").upper()

            if len(data) == 0:
                issues.append(
                    ValidationIssue(
                        row_index=None,
                        column_name=column_name,
                        rule="required_column",
                        severity=severity,
                        message=f"Required column '{column_name}' is missing.",
                    )
                )
            else:
                for position, row_index in enumerate(data.index):
                    issues.append(
                        ValidationIssue(
                            row_index=row_index,
                            column_name=column_name,
                            rule="required_column",
                            severity=severity,
                            message=f"Required column '{column_name}' is missing.",
                        )
                    )

                    if severity == "ERROR":
                        row_has_error[position] = True
    # Apply column-level validation.
    for column_config in schema["columns"]:
        column_issues, error_positions = _validate_column(
            data,
            column_config,
        )

        issues.extend(column_issues)

        for position in error_positions:
            row_has_error[position] = True

    # Apply dataset-level constraints.
    for constraint in schema["constraints"]:
        if constraint["type"] == "unique":
            constraint_issues, error_positions = (
                _validate_unique_constraint(data, constraint)
            )

            issues.extend(constraint_issues)

            for position in error_positions:
                row_has_error[position] = True

    # Detect unexpected columns.
    unexpected_columns = set(data.columns) - expected_columns

    unexpected_severity = (
        schema.get("settings", {})
        .get("unexpected_columns", "warning")
        .upper()
    )

    for column_name in sorted(unexpected_columns):
        issues.append(
            ValidationIssue(
                row_index=None,
                column_name=column_name,
                rule="unexpected_column",
                severity=unexpected_severity,
                message=f"Unexpected column '{column_name}' found.",
            )
        )

    # Separate valid and rejected records.
    valid_positions = [
        position
        for position, has_error in enumerate(row_has_error)
        if not has_error
    ]

    rejected_positions = [
        position
        for position, has_error in enumerate(row_has_error)
        if has_error
    ]

    valid_data = data.iloc[valid_positions].copy()
    rejected_data = data.iloc[rejected_positions].copy()

    return ValidationResult(
        valid_data=valid_data,
        rejected_data=rejected_data,
        issues=issues,
        schema_name=schema["dataset"]["name"],
        schema_version=schema["dataset"]["version"],
        rejected_row_indexes=rejected_data.index.tolist(),
    )
