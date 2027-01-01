-- Associate dataset-level validation issues with their validation run.
--
-- Record-level issues are linked through result_id.
-- Dataset-level issues are linked directly through validation_run_id.

ALTER TABLE quality.validation_issues
    ADD COLUMN validation_run_id UUID;

ALTER TABLE quality.validation_issues
    ADD CONSTRAINT fk_validation_issues_validation_run
    FOREIGN KEY (validation_run_id)
    REFERENCES quality.validation_runs (validation_run_id);

-- Enforce mutually exclusive lineage for newly inserted or updated rows.
-- NOT VALID preserves compatibility with any existing legacy dataset-level
-- issues that were created before validation_run_id was introduced.

ALTER TABLE quality.validation_issues
    ADD CONSTRAINT chk_validation_issue_run_scope
    CHECK (
        (
            result_id IS NOT NULL
            AND validation_run_id IS NULL
        )
        OR
        (
            result_id IS NULL
            AND validation_run_id IS NOT NULL
        )
    ) NOT VALID;