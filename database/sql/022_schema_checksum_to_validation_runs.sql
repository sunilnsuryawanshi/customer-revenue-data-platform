
ALTER TABLE quality.validation_runs
ADD COLUMN schema_checksum VARCHAR(64);

ALTER TABLE quality.validation_runs
ADD CONSTRAINT chk_validation_schema_checksum
CHECK (
    schema_checksum IS NULL
    OR schema_checksum ~ '^[0-9a-fA-F]{64}$'
);
