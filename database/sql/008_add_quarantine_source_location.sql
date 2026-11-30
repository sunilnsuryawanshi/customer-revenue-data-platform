
BEGIN;

-- Add source location metadata to quarantined records.
ALTER TABLE audit.quarantined_records
    ADD COLUMN source_location JSONB NOT NULL;

-- Ensure source location is always a JSON object.
ALTER TABLE audit.quarantined_records
    ADD CONSTRAINT chk_quarantine_source_location
    CHECK (
        jsonb_typeof(source_location) = 'object'
    );

COMMIT;
