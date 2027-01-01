
from typing import Any

from validation.models import (
    BronzeRecord,
    BronzeValidationIssue,
    RecordValidationResult,
    ValidationBatchResult,
)
from validation.rules import (
    is_allowed_value,
    is_blank,
    is_missing,
    is_valid_type,
    is_within_range,
)


def _normalize_severity(severity: str) -> str:
    """Normalize configured severity to the database representation."""
    return severity.upper()


def _create_issue(
    *,
    record_id: int | None,
    column_name: str | None,
    rule: str,
    severity: str,
    message: str,
    value: Any = None,
) -> BronzeValidationIssue:
    """Create a normalized validation issue."""
    return BronzeValidationIssue(
        record_id=record_id,
        column_name=column_name,
        rule=rule,
        severity=_normalize_severity(severity),
        message=message,
        value=value,
    )


def _validate_column(
    record: BronzeRecord,
    column_config: dict[str, Any],
) -> list[BronzeValidationIssue]:
    """Evaluate all applicable rules for one record column."""
    issues: list[BronzeValidationIssue] = []

    column_name = column_config["name"]
    expected_type = column_config["type"]
    severity = column_config.get("severity", "error")
    required = column_config.get("required", False)
    allow_blank = column_config.get("allow_blank", False)

    if column_name not in record.raw_data:
        if required:
            issues.append(
                _create_issue(
                    record_id=record.record_id,
                    column_name=column_name,
                    rule="required",
                    severity=severity,
                    message=f"Required column '{column_name}' is missing.",
                )
            )
        return issues

    value = record.raw_data[column_name]

    if is_missing(value):
        if required:
            issues.append(
                _create_issue(
                    record_id=record.record_id,
                    column_name=column_name,
                    rule="required",
                    severity=severity,
                    message=f"Required column '{column_name}' has no value.",
                    value=value,
                )
            )
        return issues

    if is_blank(value):
        if not allow_blank:
            issues.append(
                _create_issue(
                    record_id=record.record_id,
                    column_name=column_name,
                    rule="blank",
                    severity=severity,
                    message=f"Column '{column_name}' cannot be blank.",
                    value=value,
                )
            )
        return issues

    if not is_valid_type(value, expected_type):
        issues.append(
            _create_issue(
                record_id=record.record_id,
                column_name=column_name,
                rule="type",
                severity=severity,
                message=(
                    f"Column '{column_name}' must have type "
                    f"'{expected_type}'."
                ),
                value=value,
            )
        )
        return issues

    allowed_values = column_config.get("allowed_values")

    if (
        allowed_values is not None
        and not is_allowed_value(value, allowed_values)
    ):
        issues.append(
            _create_issue(
                record_id=record.record_id,
                column_name=column_name,
                rule="allowed_values",
                severity=severity,
                message=(
                    f"Value in column '{column_name}' is not "
                    "one of the configured allowed values."
                ),
                value=value,
            )
        )

    minimum = column_config.get("min")
    maximum = column_config.get("max")

    if (
        (minimum is not None or maximum is not None)
        and not is_within_range(value, minimum, maximum)
    ):
        issues.append(
            _create_issue(
                record_id=record.record_id,
                column_name=column_name,
                rule="range",
                severity=severity,
                message=(
                    f"Value in column '{column_name}' is outside "
                    f"the configured range [{minimum}, {maximum}]."
                ),
                value=value,
            )
        )

    return issues


def _validate_uniqueness(
    record: BronzeRecord,
    uniqueness_results: dict[int, list[str]],
    constraints: dict[str, dict[str, Any]],
) -> list[BronzeValidationIssue]:
    """Convert database uniqueness findings into validation issues."""
    issues: list[BronzeValidationIssue] = []

    violated_constraints = uniqueness_results.get(record.record_id, [])

    for constraint_name in violated_constraints:
        constraint = constraints.get(constraint_name)

        if constraint is None:
            raise ValueError(
                f"Unknown uniqueness constraint: '{constraint_name}'."
            )

        columns = constraint["columns"]
        severity = constraint.get("severity", "error")

        if len(columns) == 1:
            column_name = columns[0]
            observed_value = record.raw_data.get(column_name)
            description = (
                f"Value in column '{column_name}' is duplicated."
            )
        else:
            column_name = None
            observed_value = {
                name: record.raw_data.get(name)
                for name in columns
            }
            description = (
                f"Combination of columns {columns} is duplicated."
            )

        issues.append(
            _create_issue(
                record_id=record.record_id,
                column_name=column_name,
                rule=constraint_name,
                severity=severity,
                message=description,
                value=observed_value,
            )
        )

    return issues


def _validate_unexpected_columns(
    records: list[BronzeRecord],
    schema: dict[str, Any],
) -> list[BronzeValidationIssue]:
    """Identify distinct unexpected columns in the current batch."""
    configured_columns = {
        column["name"]
        for column in schema["columns"]
    }

    unexpected_columns = {
        column_name
        for record in records
        for column_name in record.raw_data
        if column_name not in configured_columns
    }

    severity = schema.get("settings", {}).get(
        "unexpected_columns",
        "warning",
    )

    return [
        _create_issue(
            record_id=None,
            column_name=None,
            rule="unexpected_column",
            severity=severity,
            message=(
                f"Unexpected column '{column_name}' was found "
                "in the source data."
            ),
            value=column_name,
        )
        for column_name in sorted(unexpected_columns)
    ]


def validate_batch(
    records: list[BronzeRecord],
    schema: dict[str, Any],
    uniqueness_results: dict[int, list[str]],
) -> ValidationBatchResult:
    """Validate a batch of Bronze records against a dataset schema."""
    if not isinstance(records, list):
        raise TypeError("records must be a list of BronzeRecord objects.")

    if not isinstance(schema, dict):
        raise TypeError("schema must be a dictionary.")

    if not isinstance(uniqueness_results, dict):
        raise TypeError("uniqueness_results must be a dictionary.")

    if not records:
        return ValidationBatchResult()

    if not all(isinstance(record, BronzeRecord) for record in records):
        raise TypeError("Every item in records must be a BronzeRecord.")

    constraints = {
        constraint["name"]: constraint
        for constraint in schema.get("constraints", [])
        if constraint.get("type") == "unique"
    }

    record_results: list[RecordValidationResult] = []

    for record in records:
        issues: list[BronzeValidationIssue] = []

        for column_config in schema["columns"]:
            issues.extend(_validate_column(record, column_config))

        issues.extend(
            _validate_uniqueness(
                record,
                uniqueness_results,
                constraints,
            )
        )

        outcome = (
            "REJECTED"
            if any(issue.severity == "ERROR" for issue in issues)
            else "ACCEPTED"
        )

        record_results.append(
            RecordValidationResult(
                record_id=record.record_id,
                outcome=outcome,
                issues=tuple(issues),
            )
        )

    dataset_issues = _validate_unexpected_columns(records, schema)

    return ValidationBatchResult(
        record_results=record_results,
        dataset_issues=dataset_issues,
    )
