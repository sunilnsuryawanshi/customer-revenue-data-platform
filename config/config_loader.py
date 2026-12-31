import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent
CONFIG_DIR = BASE_DIR / "config" / "application"


# ---------------------------------------------------------
# Pydantic configuration models
# ---------------------------------------------------------


class StrictConfigModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ApplicationConfig(StrictConfigModel):
    name: str = Field(min_length=1)
    environment: Literal["development", "testing", "production"]
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    timezone: str = Field(min_length=1)



class SourceConfig(StrictConfigModel):
    name: str = Field(min_length=1)

    landing_directory: str = Field(min_length=1)
    file_patterns: list[str] = Field(min_length=1)
    supported_formats: list[Literal["csv", "xlsx", "json"]] = Field(
        min_length=1
    )

    encoding: str = "utf-8"
    delimiter: str = ","
    has_header: bool = True
    header_row: int = Field(default=1, ge=1)

    sheet_name: str | None = None
    record_path: str | None = None

    schema_name: str = Field(min_length=1)
    schema_version: int = Field(ge=1)

    @field_validator("file_patterns")
    @classmethod
    def validate_file_patterns(cls, patterns: list[str]) -> list[str]:
        cleaned = [pattern.strip() for pattern in patterns]

        if any(not pattern for pattern in cleaned):
            raise ValueError("File patterns cannot be empty.")

        if len(cleaned) != len(set(cleaned)):
            raise ValueError("File patterns must be unique.")

        for pattern in cleaned:
            if "/" in pattern or "\\" in pattern:
                raise ValueError(
                    "File patterns must contain filenames, not directory paths."
                )

        return cleaned

    @field_validator("supported_formats")
    @classmethod
    def validate_supported_formats(
        cls,
        formats: list[str],
    ) -> list[str]:
        if len(formats) != len(set(formats)):
            raise ValueError("Supported formats must be unique.")

        return formats



class IngestionConfig(StrictConfigModel):
    batch_size: int = Field(gt=0)
    allow_partial_success: bool

    max_retries: int = Field(ge=0)
    retry_backoff_seconds: list[int]

    snapshot_directory: str = Field(min_length=1)
    successful_snapshot_retention_days: int = Field(ge=0)
    failed_snapshot_retention_days: int = Field(ge=0)

    recovery_max_attempts: int = Field(ge=1)

    quarantine_warning_threshold_percent: float = Field(ge=0, le=100)
    quarantine_critical_threshold_percent: float = Field(ge=0, le=100)
    quarantine_alert_minimum_rows: int = Field(ge=1)

    @model_validator(mode="after")
    def validate_retry_configuration(self):
        if len(self.retry_backoff_seconds) != self.max_retries:
            raise ValueError(
                "retry_backoff_seconds must contain exactly max_retries entries."
            )

        if any(delay <= 0 for delay in self.retry_backoff_seconds):
            raise ValueError("Retry delays must be positive.")

        if (
            self.quarantine_critical_threshold_percent
            < self.quarantine_warning_threshold_percent
        ):
            raise ValueError(
                "Critical quarantine threshold cannot be lower "
                "than the warning threshold."
            )

        return self


# ---------------------------------------------------------
# Environment overrides
# ---------------------------------------------------------


class EnvironmentOverrides(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=BASE_DIR / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_environment: str | None = None
    app_log_level: str | None = None

    ingestion_batch_size: int | None = Field(default=None, gt=0)
    ingestion_snapshot_directory: str | None = None


# ---------------------------------------------------------
# Configuration document and bundle
# ---------------------------------------------------------


@dataclass(frozen=True)
class LoadedConfig[T: BaseModel]:
    config_name: str
    version: int
    checksum: str
    path: Path
    data: T


@dataclass(frozen=True)
class ConfigBundle:
    application: LoadedConfig[ApplicationConfig]
    source: LoadedConfig[SourceConfig]
    ingestion: LoadedConfig[IngestionConfig]

    config_version: str
    config_checksum: str
    source_config_ref: str


# ---------------------------------------------------------
# YAML loading and validation
# ---------------------------------------------------------


def load_yaml_config[T: BaseModel](
    path: Path,
    model_type: type[T],
    expected_name: str,
) -> LoadedConfig[T]:

    if not path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {path}")

    raw_bytes = path.read_bytes()

    try:
        parsed = yaml.safe_load(raw_bytes)
    except yaml.YAMLError as exc:
        raise ValueError(f"Invalid YAML in {path.name}") from exc

    if not isinstance(parsed, dict):
        raise ValueError( # noqa: TRY004
            f"{path.name} must contain a YAML mapping.")

    config_name = parsed.get("config_name")
    version = parsed.get("version")

    if config_name != expected_name:
        raise ValueError(
            f"Expected configuration '{expected_name}', received '{config_name}'."
        )

    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        raise ValueError(f"{path.name} must contain a positive integer version.")

    if expected_name not in parsed:
        raise ValueError(f"Missing '{expected_name}' section in {path.name}.")

    validated_data = model_type.model_validate(parsed[expected_name])

    checksum = hashlib.sha256(raw_bytes).hexdigest()

    return LoadedConfig(
        config_name=config_name,
        version=version,
        checksum=checksum,
        path=path,
        data=validated_data,
    )


# ---------------------------------------------------------
# Environment override application
# ---------------------------------------------------------


def apply_environment_overrides(
    application: ApplicationConfig,
    ingestion: IngestionConfig,
    overrides: EnvironmentOverrides,
) -> tuple[ApplicationConfig, IngestionConfig]:

    application_updates = {}
    ingestion_updates = {}

    if overrides.app_environment is not None:
        application_updates["environment"] = overrides.app_environment

    if overrides.app_log_level is not None:
        application_updates["log_level"] = overrides.app_log_level.upper()

    if overrides.ingestion_batch_size is not None:
        ingestion_updates["batch_size"] = overrides.ingestion_batch_size

    if overrides.ingestion_snapshot_directory is not None:
        ingestion_updates["snapshot_directory"] = overrides.ingestion_snapshot_directory

    effective_application = ApplicationConfig.model_validate(
        {
            **application.model_dump(),
            **application_updates,
        }
    )

    effective_ingestion = IngestionConfig.model_validate(
        {
            **ingestion.model_dump(),
            **ingestion_updates,
        }
    )

    return effective_application, effective_ingestion


# ---------------------------------------------------------
# Combined configuration loading
# ---------------------------------------------------------


def load_config_bundle(
    config_dir: Path = CONFIG_DIR,
    overrides: EnvironmentOverrides | None = None,
) -> ConfigBundle:

    application_document = load_yaml_config(
        config_dir / "app.yaml",
        ApplicationConfig,
        "application",
    )

    source_document = load_yaml_config(
        config_dir / "source.yaml",
        SourceConfig,
        "source",
    )

    ingestion_document = load_yaml_config(
        config_dir / "ingestion.yaml",
        IngestionConfig,
        "ingestion",
    )

    if overrides is None:
        overrides = EnvironmentOverrides()

    effective_application, effective_ingestion = apply_environment_overrides(
        application_document.data,
        ingestion_document.data,
        overrides,
    )

    application_document = LoadedConfig(
        config_name=application_document.config_name,
        version=application_document.version,
        checksum=application_document.checksum,
        path=application_document.path,
        data=effective_application,
    )

    ingestion_document = LoadedConfig(
        config_name=ingestion_document.config_name,
        version=ingestion_document.version,
        checksum=ingestion_document.checksum,
        path=ingestion_document.path,
        data=effective_ingestion,
    )

    config_version = (
        f"app-{application_document.version}."
        f"source-{source_document.version}."
        f"ingestion-{ingestion_document.version}"
    )

    checksum_payload = {
        "application_yaml_checksum": application_document.checksum,
        "source_yaml_checksum": source_document.checksum,
        "ingestion_yaml_checksum": ingestion_document.checksum,
        "effective_application": application_document.data.model_dump(),
        "effective_source": source_document.data.model_dump(),
        "effective_ingestion": ingestion_document.data.model_dump(),
    }

    canonical_payload = json.dumps(
        checksum_payload,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")

    config_checksum = hashlib.sha256(canonical_payload).hexdigest()

    source_config_ref = f"source.yaml:v{source_document.version}"

    return ConfigBundle(
        application=application_document,
        source=source_document,
        ingestion=ingestion_document,
        config_version=config_version,
        config_checksum=config_checksum,
        source_config_ref=source_config_ref,
    )
