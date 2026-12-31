from pathlib import Path

import pytest
from pydantic import ValidationError

from config.config_loader import (
    ApplicationConfig,
    EnvironmentOverrides,
    IngestionConfig,
    SourceConfig,
    load_config_bundle,
    load_yaml_config,
)

CONFIG_DIR = Path(__file__).resolve().parents[1] / "config" / "application"


def test_load_application_config():
    result = load_yaml_config(
        CONFIG_DIR / "app.yaml",
        ApplicationConfig,
        "application",
    )

    assert result.config_name == "application"
    assert result.version == 1
    assert result.data.environment == "development"
    assert len(result.checksum) == 64


def test_load_source_config():
    result = load_yaml_config(
        CONFIG_DIR / "source.yaml",
        SourceConfig,
        "source",
    )

    assert result.data.name == "telco_customer"
    assert result.data.landing_directory == "data/incoming"
    assert result.data.file_patterns == [
        "*.csv",
        "*.xlsx",
        "*.json",
    ]
    assert result.data.supported_formats == [
        "csv",
        "xlsx",
        "json",
    ]
    assert result.data.schema_name == "telco_customer"


def test_load_ingestion_config():
    result = load_yaml_config(
        CONFIG_DIR / "ingestion.yaml",
        IngestionConfig,
        "ingestion",
    )

    assert result.data.max_retries == 3
    assert result.data.retry_backoff_seconds == [5, 10, 20]


def test_missing_config_file():
    with pytest.raises(FileNotFoundError):
        load_yaml_config(
            CONFIG_DIR / "missing.yaml",
            ApplicationConfig,
            "application",
        )


def test_invalid_yaml_root(tmp_path):
    path = tmp_path / "invalid.yaml"
    path.write_text("- item1\n- item2\n", encoding="utf-8")

    with pytest.raises(ValueError, match="mapping"):
        load_yaml_config(path, ApplicationConfig, "application")


def test_wrong_config_name(tmp_path):
    path = tmp_path / "app.yaml"
    path.write_text(
        "config_name: wrong\nversion: 1\napplication: {}\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Expected configuration"):
        load_yaml_config(path, ApplicationConfig, "application")


def test_unknown_application_field_rejected():
    with pytest.raises(ValidationError):
        ApplicationConfig.model_validate(
            {
                "name": "test",
                "environment": "development",
                "log_level": "INFO",
                "timezone": "UTC",
                "unexpected": True,
            }
        )


def test_invalid_retry_configuration():
    with pytest.raises(ValidationError):
        IngestionConfig.model_validate(
            {
                "batch_size": 1000,
                "allow_partial_success": True,
                "max_retries": 3,
                "retry_backoff_seconds": [5, 10],
                "snapshot_directory": "data/snapshots",
                "successful_snapshot_retention_days": 30,
                "failed_snapshot_retention_days": 14,
                "recovery_max_attempts": 5,
                "quarantine_warning_threshold_percent": 10,
                "quarantine_critical_threshold_percent": 50,
                "quarantine_alert_minimum_rows": 100,
            }
        )


def test_load_complete_config_bundle():
    bundle = load_config_bundle(
        config_dir=CONFIG_DIR,
        overrides=EnvironmentOverrides(),
    )

    assert bundle.config_version == "app-1.source-2.ingestion-1"
    assert bundle.source_config_ref == "source.yaml:v2"
    assert len(bundle.config_checksum) == 64


def test_environment_overrides():
    overrides = EnvironmentOverrides(
        app_environment="production",
        app_log_level="DEBUG",
        ingestion_batch_size=500,
    )

    bundle = load_config_bundle(
        config_dir=CONFIG_DIR,
        overrides=overrides,
    )

    assert bundle.application.data.environment == "production"
    assert bundle.application.data.log_level == "DEBUG"
    assert bundle.ingestion.data.batch_size == 500


def test_environment_override_changes_effective_checksum():
    default_bundle = load_config_bundle(
        config_dir=CONFIG_DIR,
        overrides=EnvironmentOverrides(),
    )

    overridden_bundle = load_config_bundle(
        config_dir=CONFIG_DIR,
        overrides=EnvironmentOverrides(ingestion_batch_size=500),
    )

    assert default_bundle.config_checksum != overridden_bundle.config_checksum
