-- Extend validation issue severity to support informational findings.

ALTER TABLE quality.validation_issues
    DROP CONSTRAINT chk_validation_issue_severity;

ALTER TABLE quality.validation_issues
    ADD CONSTRAINT chk_validation_issue_severity
    CHECK (
        severity IN ('ERROR', 'WARNING', 'INFO')
    );