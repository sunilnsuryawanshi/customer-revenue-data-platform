
CREATE UNIQUE INDEX IF NOT EXISTS
    uq_ingestion_active_or_successful_batch
ON audit.ingestion_runs (
    source_name,
    file_checksum
)
WHERE
    status IN ('running', 'succeeded')
    AND file_checksum IS NOT NULL;
