
from dataclasses import dataclass, field
from typing import Any, Literal

Severity = Literal["ERROR", "WARNING", "INFO"]
RecordOutcome = Literal["ACCEPTED", "REJECTED"]
QualityStatus = Literal["PASSED", "PARTIAL", "REJECTED_ALL"]


# Existing DataFrame validation models.
# Preserve these interfaces for existing consumers and tests.

@dataclass(frozen=True)
class ValidationIssue:
    """Represents an individual DataFrame validation issue."""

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
        return sum(issue.severity == "ERROR" for issue in self.issues)

    @property
    def warning_count(self) -> int:
        return sum(issue.severity == "WARNING" for issue in self.issues)

    @property
    def info_count(self) -> int:
        return sum(issue.severity == "INFO" for issue in self.issues)


# New Bronze-oriented validation models.

@dataclass(frozen=True)
class BronzeRecord:
    """Represents a source record retrieved from Bronze."""

    record_id: int
    raw_data: dict[str, Any]


@dataclass(frozen=True)
class BronzeValidationIssue:
    """Represents a validation finding associated with a Bronze record."""

    record_id: int | None
    column_name: str | None
    rule: str
    severity: Severity
    message: str
    value: Any = None


@dataclass(frozen=True)
class RecordValidationResult:
    """Contains the validation outcome and findings for one Bronze record."""

    record_id: int
    outcome: RecordOutcome
    issues: tuple[BronzeValidationIssue, ...] = ()


@dataclass
class ValidationBatchResult:
    """Contains validation results for one processed batch."""

    record_results: list[RecordValidationResult] = field(default_factory=list)
    dataset_issues: list[BronzeValidationIssue] = field(default_factory=list)

    @property
    def records_evaluated(self) -> int:
        return len(self.record_results)

    @property
    def records_accepted(self) -> int:
        return sum(
            result.outcome == "ACCEPTED"
            for result in self.record_results
        )

    @property
    def records_rejected(self) -> int:
        return sum(
            result.outcome == "REJECTED"
            for result in self.record_results
        )


@dataclass(frozen=True)
class ValidationSummary:
    """Contains aggregate statistics for a completed validation run."""

    records_evaluated: int
    records_accepted: int
    records_rejected: int

    @property
    def quality_status(self) -> QualityStatus:
        if self.records_rejected == 0:
            return "PASSED"

        if self.records_accepted == 0:
            return "REJECTED_ALL"

        return "PARTIAL"
