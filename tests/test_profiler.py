
import pandas as pd
import pytest

from profiling.profiler import (
    DatasetProfile,
    ColumnProfile,
    profile_dataset,
)


def test_profile_dataset_overview():
    data = pd.DataFrame({
        "name": ["Alice", "Bob", "Alice"],
        "age": [25, 30, 25],
    })

    result = profile_dataset(data)

    assert isinstance(result, DatasetProfile)
    assert result.row_count == 3
    assert result.column_count == 2
    assert result.duplicate_row_count == 1
    assert result.memory_usage_bytes > 0


def test_numeric_column_statistics():
    data = pd.DataFrame({
        "age": [20, 30, 40, 50]
    })

    result = profile_dataset(data)
    profile = result.column_profiles[0]

    assert isinstance(profile, ColumnProfile)
    assert profile.data_type == "int64"
    assert profile.statistics["mean"] == 35.0
    assert profile.statistics["median"] == 35.0
    assert profile.statistics["min"] == 20.0
    assert profile.statistics["max"] == 50.0


def test_categorical_column_statistics():
    data = pd.DataFrame({
        "city": ["Pune", "Mumbai", "Pune", "Delhi"]
    })

    profile = profile_dataset(data).column_profiles[0]

    assert profile.unique_count == 3
    assert profile.duplicate_count == 1
    assert profile.statistics["most_frequent_value"] == "Pune"
    assert profile.statistics["most_frequent_count"] == 2


def test_null_and_blank_counts():
    data = pd.DataFrame({
        "name": ["Alice", "Bob", "Alice", "", None, "  "]
    })

    profile = profile_dataset(data).column_profiles[0]

    assert profile.null_count == 1
    assert profile.blank_count == 2
    assert profile.unique_count == 2
    assert profile.duplicate_count == 1


def test_datetime_column_statistics():
    data = pd.DataFrame({
        "created_at": pd.to_datetime([
            "2025-01-01",
            "2025-02-01",
            "2025-03-01",
        ])
    })

    profile = profile_dataset(data).column_profiles[0]

    assert profile.data_type.startswith("datetime64")
    assert profile.statistics["min"].startswith("2025-01-01")
    assert profile.statistics["max"].startswith("2025-03-01")


def test_empty_dataframe():
    data = pd.DataFrame()

    result = profile_dataset(data)

    assert result.row_count == 0
    assert result.column_count == 0
    assert result.duplicate_row_count == 0
    assert result.column_profiles == []


def test_empty_dataframe_with_columns():
    data = pd.DataFrame({
        "name": pd.Series(dtype="object"),
        "age": pd.Series(dtype="int64"),
    })

    result = profile_dataset(data)

    assert result.row_count == 0
    assert result.column_count == 2
    assert len(result.column_profiles) == 2


def test_boolean_column():
    data = pd.DataFrame({
        "active": [True, False, True]
    })

    profile = profile_dataset(data).column_profiles[0]

    assert profile.statistics["value_counts"] == {
        "True": 2,
        "False": 1,
    }


def test_original_dataframe_is_not_modified():
    data = pd.DataFrame({
        "name": ["Alice", "Bob", "Alice"],
        "age": [25, 30, 25],
    })

    original = data.copy(deep=True)

    profile_dataset(data)

    pd.testing.assert_frame_equal(data, original)


def test_non_dataframe_input_raises_error():
    with pytest.raises(TypeError, match="pandas DataFrame"):
        profile_dataset([1, 2, 3])
