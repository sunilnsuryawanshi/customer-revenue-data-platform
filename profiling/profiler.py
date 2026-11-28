
from dataclasses import dataclass, field
from typing import Any

import pandas as pd
from pandas.api.types import (
    is_bool_dtype,
    is_datetime64_any_dtype,
    is_numeric_dtype,
)


@dataclass
class ColumnProfile:
    """Profiling metrics for an individual DataFrame column."""

    column_name: str
    data_type: str
    null_count: int
    blank_count: int
    unique_count: int
    duplicate_count: int
    unique_percentage: float
    statistics: dict[str, Any] = field(default_factory=dict)


@dataclass
class DatasetProfile:
    """Overall profiling results for a DataFrame."""

    row_count: int
    column_count: int
    duplicate_row_count: int
    memory_usage_bytes: int
    column_profiles: list[ColumnProfile]



def _profile_column(column_name: str, series: pd.Series) -> ColumnProfile:
    """Generate profiling metrics for one column."""

    row_count = len(series)
    null_count = int(series.isna().sum())

    is_string_column = (
        pd.api.types.is_object_dtype(series.dtype)
        or isinstance(series.dtype, pd.StringDtype)
    )

    if is_string_column:
        blank_mask = series.map(
            lambda value: isinstance(value, str) and not value.strip()
        )
        blank_count = int(blank_mask.sum())
    else:
        blank_mask = pd.Series(False, index=series.index)
        blank_count = 0

    valid_values = series[series.notna() & ~blank_mask]

    unique_count = int(valid_values.nunique())
    duplicate_count = len(valid_values) - unique_count

    unique_percentage = (
        round(unique_count / row_count * 100, 2)
        if row_count
        else 0.0
    )

    statistics = {}

    if is_bool_dtype(series.dtype):
        statistics["value_counts"] = {
            str(key): int(value)
            for key, value in valid_values.value_counts().items()
        }

    elif is_numeric_dtype(series.dtype):
        statistics = {
            "mean": float(valid_values.mean()) if not valid_values.empty else None,
            "median": float(valid_values.median()) if not valid_values.empty else None,
            "std": (
                float(valid_values.std())
                if len(valid_values) > 1
                else None
            ),
            "min": (
                float(valid_values.min())
                if not valid_values.empty
                else None
            ),
            "max": (
                float(valid_values.max())
                if not valid_values.empty
                else None
            ),
        }

    elif is_datetime64_any_dtype(series.dtype):
        statistics = {
            "min": (
                valid_values.min().isoformat()
                if not valid_values.empty else None
            ),
            "max": (
                valid_values.max().isoformat()
                if not valid_values.empty else None
            ),
        }

    else:
        value_counts = valid_values.value_counts()

        statistics = {
            "most_frequent_value": (
                str(value_counts.index[0])
                if not value_counts.empty else None
            ),
            "most_frequent_count": (
                int(value_counts.iloc[0])
                if not value_counts.empty else 0
            ),
            "cardinality": unique_count,
        }

    return ColumnProfile(
        column_name=column_name,
        data_type=str(series.dtype),
        null_count=null_count,
        blank_count=blank_count,
        unique_count=unique_count,
        duplicate_count=duplicate_count,
        unique_percentage=unique_percentage,
        statistics=statistics,
    )



def profile_dataset(data: pd.DataFrame) -> DatasetProfile:
    """
    Generate structured profiling metrics for a DataFrame.

    The input DataFrame is not modified.
    """

    if not isinstance(data, pd.DataFrame):
        raise TypeError("Input must be a pandas DataFrame.")

    column_profiles = [
        _profile_column(column_name, data[column_name])
        for column_name in data.columns
    ]

    return DatasetProfile(
        row_count=len(data),
        column_count=len(data.columns),
        duplicate_row_count=int(data.duplicated().sum()),
        memory_usage_bytes=int(
            data.memory_usage(index=True, deep=True).sum()
        ),
        column_profiles=column_profiles,
    )
