CREATE TABLE IF NOT EXISTS audit.transformation_runs (

    transformation_run_id UUID PRIMARY KEY,

    layer TEXT NOT NULL,

    validation_run_id UUID,

    upstream_transformation_run_id UUID,

    dbt_invocation_id UUID NOT NULL,

    execution_status TEXT NOT NULL
        DEFAULT 'RUNNING',

    started_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    error_message TEXT,

    CONSTRAINT fk_transformation_validation_run
        FOREIGN KEY (validation_run_id)
        REFERENCES quality.validation_runs (validation_run_id),

    CONSTRAINT fk_transformation_upstream_run
        FOREIGN KEY (upstream_transformation_run_id)
        REFERENCES audit.transformation_runs (transformation_run_id),

    CONSTRAINT chk_transformation_layer
        CHECK (layer IN ('SILVER', 'GOLD')),

    CONSTRAINT chk_transformation_execution_status
        CHECK (
            execution_status IN (
                'RUNNING',
                'SUCCEEDED',
                'FAILED'
            )
        ),

    CONSTRAINT chk_transformation_lineage
        CHECK (
            (
                layer = 'SILVER'
                AND validation_run_id IS NOT NULL
                AND upstream_transformation_run_id IS NULL
            )
            OR
            (
                layer = 'GOLD'
                AND validation_run_id IS NULL
                AND upstream_transformation_run_id IS NOT NULL
            )
        ),

    CONSTRAINT chk_transformation_completed_at
        CHECK (
            (execution_status = 'RUNNING' AND completed_at IS NULL)
            OR
            (execution_status IN ('SUCCEEDED', 'FAILED')
                AND completed_at IS NOT NULL)
        )
);