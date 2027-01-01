CREATE TABLE IF NOT EXISTS quality.validation_issues (

    issue_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    result_id BIGINT NOT NULL,

    column_name TEXT NOT NULL,

    rule TEXT NOT NULL,

    severity TEXT NOT NULL,

    message TEXT NOT NULL,

    observed_value JSONB,

    CONSTRAINT fk_validation_issues_result
        FOREIGN KEY (result_id)
        REFERENCES quality.record_quality_results (result_id),

    CONSTRAINT chk_validation_issue_severity
        CHECK (severity IN ('ERROR', 'WARNING'))
);