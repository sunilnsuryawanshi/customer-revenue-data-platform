
import os

import pytest

from config.config_loader import SourceConfig
from ingestion.source_discovery import SourceDiscovery


def make_source_config() -> SourceConfig:
    return SourceConfig(
        name="telco_customer",
        landing_directory="data/incoming",
        file_patterns=["*.csv", "*.xlsx", "*.json"],
        supported_formats=["csv", "xlsx", "json"],
        encoding="utf-8",
        delimiter=",",
        has_header=True,
        header_row=1,
        sheet_name=None,
        record_path=None,
        schema_name="telco_customer",
        schema_version=1,
    )


@pytest.fixture
def discovery(tmp_path):
    return SourceDiscovery(
        source_config=make_source_config(),
        min_file_age_seconds=60,
        project_root=tmp_path,
    )


def test_discover_all_supported_formats(discovery):
    discovery.landing_directory.mkdir(parents=True)

    expected_names = [
        "customers.csv",
        "customers.xlsx",
        "customers.json",
    ]

    for name in expected_names:
        file_path = discovery.landing_directory / name
        file_path.touch()
        os.utime(file_path, (900, 900))

    discovered = discovery.discover(current_time=1000)

    assert {path.name for path in discovered} == set(expected_names)


def test_discover_ignores_unsupported_formats(discovery):
    discovery.landing_directory.mkdir(parents=True)

    for name in [
        "customers.csv",
        "customers.txt",
        "customers.xml",
    ]:
        file_path = discovery.landing_directory / name
        file_path.touch()
        os.utime(file_path, (900, 900))

    discovered = discovery.discover(current_time=1000)

    assert [path.name for path in discovered] == ["customers.csv"]


def test_discover_respects_file_stability_window(discovery):
    discovery.landing_directory.mkdir(parents=True)

    stable_file = discovery.landing_directory / "stable.csv"
    recent_file = discovery.landing_directory / "recent.csv"

    stable_file.touch()
    recent_file.touch()

    os.utime(stable_file, (900, 900))
    os.utime(recent_file, (970, 970))

    discovered = discovery.discover(current_time=1000)

    assert [path.name for path in discovered] == ["stable.csv"]


def test_manual_file_selection_bypasses_stability_window(discovery):
    discovery.landing_directory.mkdir(parents=True)

    recent_file = discovery.landing_directory / "recent.csv"
    recent_file.touch()

    os.utime(recent_file, (970, 970))

    discovered = discovery.discover(
        manual_file_name="recent.csv",
        current_time=1000,
    )

    assert len(discovered) == 1
    assert discovered[0].name == "recent.csv"


def test_validate_file_rejects_invalid_filename(discovery):
    discovery.landing_directory.mkdir(parents=True)

    with pytest.raises(ValueError, match="Invalid incoming filename"):
        discovery.validate_file("../outside.csv")


def test_validate_file_rejects_unsupported_format(discovery):
    discovery.landing_directory.mkdir(parents=True)

    unsupported_file = discovery.landing_directory / "customers.txt"
    unsupported_file.touch()

    with pytest.raises(ValueError, match="does not match"):
        discovery.validate_file("customers.txt")


def test_validate_file_rejects_missing_file(discovery):
    discovery.landing_directory.mkdir(parents=True)

    with pytest.raises(FileNotFoundError):
        discovery.validate_file("missing.csv")
