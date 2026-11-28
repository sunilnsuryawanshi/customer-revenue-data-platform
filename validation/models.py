
from dataclasses import dataclass, field
from typing import Any, Literal


Severity = Literal["ERROR", "WARNING", "INFO"]


@dataclass(frozen=True)
class ValidationIssue:
    """Represents an individual data validation issue."""

    row_index: int | None
    column_name: str | None
    rule: str
    severity: Severity
    message: str
    value: Any = None


@dataclass
class ValidationResult:
    """Contains valid records, rejected records, and validation issues."""

    valid_data: Any
    rejected_data: Any
    issues: list[ValidationIssue] = field(default_factory=list)
    schema_name: str = ""
    schema_version: int = 1
    rejected_row_indexes: list[Any] = field(default_factory=list)

    @property
    def total_rows(self) -> int:
        return len(self.valid_data) + len(self.rejected_data)

    @property
    def valid_rows(self) -> int:
        return len(self.valid_data)

    @property
    def rejected_rows(self) -> int:
        return len(self.rejected_data)

    @property
    def error_count(self) -> int:
        return sum(
            issue.severity == "ERROR"
            for issue in self.issues
        )

    @property
    def warning_count(self) -> int:
        return sum(
            issue.severity == "WARNING"
            for issue in self.issues
        )

    @property
    def info_count(self) -> int:
        return sum(
            issue.severity == "INFO"
            for issue in self.issues
        )
