
BEGIN;

-- Add a reason for intentionally skipped ingestion attempts.
ALTER TABLE audit.ingestion_runs
ADD COLUMN IF NOT EXISTS skip_reason TEXT;

-- Extend the allowed ingestion statuses.
ALTER TABLE audit.ingestion_runs
DROP CONSTRAINT IF EXISTS chk_ingestion_status;

ALTER TABLE audit.ingestion_runs
ADD CONSTRAINT chk_ingestion_status
CHECK (
    status IN ('running', 'succeeded', 'failed', 'skipped')
);

-- A skipped attempt must have a reason and completion timestamp.
-- Other statuses must not have a skip reason.
ALTER TABLE audit.ingestion_runs
DROP CONSTRAINT IF EXISTS chk_ingestion_skip_reason;

ALTER TABLE audit.ingestion_runs
ADD CONSTRAINT chk_ingestion_skip_reason
CHECK (
    (
        status = 'skipped'
        AND NULLIF(BTRIM(skip_reason), '') IS NOT NULL
        AND completed_at IS NOT NULL
    )
    OR
    (
        status <> 'skipped'
        AND skip_reason IS NULL
    )
);

COMMIT;
