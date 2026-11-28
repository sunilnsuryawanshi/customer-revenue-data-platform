
from typing import Any

import pandas as pd
from datetime import datetime
from decimal import Decimal, InvalidOperation
from decimal import Decimal, InvalidOperation


def is_missing(value: Any) -> bool:
    """Check whether a value is genuinely missing."""

    if value is None:
        return True

    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def is_blank(value: Any) -> bool:
    """Check whether a string contains only whitespace."""

    return isinstance(value, str) and not value.strip()


def is_valid_type(value: Any, expected_type: str) -> bool:
    """Check whether a value matches the expected schema data type."""

    if is_missing(value) or is_blank(value):
        return False

    if expected_type == "string":
        return isinstance(value, str)

    if expected_type == "integer":
        if isinstance(value, bool):
            return False

        try:
            int(value)
            return str(value).strip() == str(int(value))
        except (ValueError, TypeError, OverflowError):
            return False

    if expected_type == "decimal":
        try:
            number = Decimal(str(value))
            return number.is_finite()
        except (InvalidOperation, ValueError, TypeError):
            return False

    if expected_type == "boolean":
        return (
            isinstance(value, bool)
            or (
                isinstance(value, str)
                and value.strip().lower() in {"true", "false"}
            )
        )

    if expected_type == "datetime":
        try:
            datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            return True
        except (ValueError, TypeError):
            return False

    return False

def is_allowed_value(value: Any, allowed_values: list[Any]) -> bool:
    """Check whether a value belongs to the allowed values."""

    return value in allowed_values

def is_within_range(
    value: Any,
    minimum: int | float | None = None,
    maximum: int | float | None = None,
) -> bool:
    """Check whether a numeric value satisfies minimum and maximum limits."""

    try:
        number = Decimal(str(value))

        if not number.is_finite():
            return False

    except (InvalidOperation, ValueError, TypeError):
        return False

    if minimum is not None and number < Decimal(str(minimum)):
        return False

    if maximum is not None and number > Decimal(str(maximum)):
        return False

    return True


def find_duplicate_values(series: pd.Series) -> pd.Series:
    """
    Identify every occurrence of duplicated values.

    All occurrences are marked True, including the first occurrence.
    Missing and blank values are excluded.
    """

    valid_values = series.notna() & ~series.map(is_blank)

    return (
        series[valid_values]
        .duplicated(keep=False)
        .reindex(series.index, fill_value=False)
    )

