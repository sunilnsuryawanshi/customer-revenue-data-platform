
import hashlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

SUPPORTED_DATA_TYPES = {
    "string",
    "integer",
    "decimal",
    "boolean",
    "datetime",
}

SUPPORTED_SEVERITIES = {
    "error",
    "warning",
    "info",
}


@dataclass(frozen=True, slots=True)
class LoadedSchema:
    """Validated schema and its source-file metadata."""

    path: Path
    schema: dict[str, Any]
    checksum: str


def validate_schema_config(schema: dict[str, Any]) -> None:
    """Validate the structure and definitions of a schema configuration."""

    if not isinstance(schema, dict):
        raise ValueError("Schema configuration must be a YAML mapping.")

    required_sections = {"dataset", "columns", "constraints"}
    missing_sections = required_sections - schema.keys()

    if missing_sections:
        raise ValueError(
            f"Missing required schema sections: {sorted(missing_sections)}"
        )

    dataset = schema["dataset"]

    if not isinstance(dataset, dict):
        raise ValueError("'dataset' must be a mapping.")

    if not isinstance(dataset.get("name"), str) or not dataset["name"].strip():
        raise ValueError("Dataset name must be a non-empty string.")

    version = dataset.get("version")

    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise ValueError("Dataset version must be a positive integer.")

    settings = schema.get("settings", {})

    if not isinstance(settings, dict):
        raise ValueError("'settings' must be a mapping.")

    unexpected_columns = settings.get("unexpected_columns", "warning")

    if unexpected_columns not in SUPPORTED_SEVERITIES:
        raise ValueError(
            "Invalid unexpected_columns severity: "
            f"{unexpected_columns}"
        )

    columns = schema["columns"]

    if not isinstance(columns, list) or not columns:
        raise ValueError("'columns' must be a non-empty list.")

    column_names = set()

    for column in columns:
        if not isinstance(column, dict):
            raise ValueError("Each column definition must be a mapping.")

        name = column.get("name")

        if not isinstance(name, str) or not name.strip():
            raise ValueError("Every column must have a non-empty name.")

        if name in column_names:
            raise ValueError(f"Duplicate column definition: {name}")

        column_names.add(name)

        if column.get("type") not in SUPPORTED_DATA_TYPES:
            raise ValueError(
                f"Unsupported data type for column '{name}': "
                f"{column.get('type')}"
            )

        if not isinstance(column.get("required"), bool):
            raise ValueError(
                f"Column '{name}' must define required as a boolean."
            )

        severity = column.get("severity", "error")

        if severity not in SUPPORTED_SEVERITIES:
            raise ValueError(
                f"Invalid severity for column '{name}': {severity}"
            )

        if "allowed_values" in column:
            if not isinstance(column["allowed_values"], list):
                raise ValueError(
                    f"'allowed_values' for column '{name}' must be a list."
                )

        if "unique" in column and not isinstance(column["unique"], bool):
            raise ValueError(
                f"'unique' for column '{name}' must be a boolean."
            )

        if "allow_blank" in column and not isinstance(
            column["allow_blank"], bool
        ):
            raise ValueError(
                f"'allow_blank' for column '{name}' must be a boolean."
            )

        for bound in ("min", "max"):
            if bound in column:
                value = column[bound]

                if (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                ):
                    raise ValueError(
                        f"'{bound}' for column '{name}' must be numeric."
                    )

        if "min" in column and "max" in column:
            if column["min"] > column["max"]:
                raise ValueError(
                    f"Minimum cannot exceed maximum for column '{name}'."
                )

    constraints = schema["constraints"]

    if not isinstance(constraints, list):
        raise ValueError("'constraints' must be a list.")

    constraint_names = set()

    for constraint in constraints:
        if not isinstance(constraint, dict):
            raise ValueError("Each constraint must be a mapping.")

        name = constraint.get("name")

        if not isinstance(name, str) or not name.strip():
            raise ValueError("Every constraint must have a name.")

        if name in constraint_names:
            raise ValueError(f"Duplicate constraint name: {name}")

        constraint_names.add(name)

        if constraint.get("type") != "unique":
            raise ValueError(
                f"Unsupported constraint type: {constraint.get('type')}"
            )

        constraint_columns = constraint.get("columns")

        if (
            not isinstance(constraint_columns, list)
            or not constraint_columns
            or not all(
                isinstance(column, str) and column.strip()
                for column in constraint_columns
            )
        ):
            raise ValueError(
                f"Constraint '{name}' must define non-empty columns."
            )

        unknown_columns = set(constraint_columns) - column_names

        if unknown_columns:
            raise ValueError(
                f"Constraint '{name}' references unknown columns: "
                f"{sorted(unknown_columns)}"
            )

        severity = constraint.get("severity", "error")

        if severity not in SUPPORTED_SEVERITIES:
            raise ValueError(
                f"Invalid severity for constraint '{name}': {severity}"
            )


def load_schema_with_checksum(schema_path: Path) -> LoadedSchema:
    """Load, validate and checksum a schema from the same file contents."""

    schema_path = Path(schema_path)

    if not schema_path.exists():
        raise FileNotFoundError(
            f"Schema configuration not found: {schema_path}"
        )

    if not schema_path.is_file():
        raise ValueError(
            f"Schema path is not a file: {schema_path}"
        )

    if schema_path.suffix.lower() not in {".yaml", ".yml"}:
        raise ValueError("Schema configuration must be a YAML file.")

    raw_bytes = schema_path.read_bytes()

    try:
        schema = yaml.safe_load(raw_bytes)

    except yaml.YAMLError as exc:
        raise ValueError(
            f"Invalid YAML configuration: {schema_path}"
        ) from exc

    validate_schema_config(schema)

    return LoadedSchema(
        path=schema_path,
        schema=schema,
        checksum=hashlib.sha256(raw_bytes).hexdigest(),
    )


def load_schema(schema_path: Path) -> dict[str, Any]:
    """Load a YAML schema file and validate its configuration."""

    return load_schema_with_checksum(schema_path).schema
