
-- Refine validation schema to support dataset-level findings
-- without requiring a record-level quality result.

ALTER TABLE quality.validation_issues
    ALTER COLUMN result_id DROP NOT NULL;

ALTER TABLE quality.validation_issues
    ALTER COLUMN column_name DROP NOT NULL;

-- Dataset-level issues must not identify a specific column.
ALTER TABLE quality.validation_issues
    ADD CONSTRAINT chk_validation_issue_scope
    CHECK (
        result_id IS NOT NULL
        OR column_name IS NULL
    );

-- Keep quality status consistent with execution lifecycle.
ALTER TABLE quality.validation_runs
    ADD CONSTRAINT chk_validation_status_consistency
    CHECK (
        (
            execution_status = 'RUNNING'
            AND quality_status = 'PENDING'
        )
        OR
        (
            execution_status = 'COMPLETED'
            AND quality_status IN (
                'PASSED',
                'PARTIAL',
                'REJECTED_ALL'
            )
        )
        OR
        (
            execution_status = 'FAILED'
            AND quality_status = 'PENDING'
        )
    );
