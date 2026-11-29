# Ingestion Pipeline Design

- **Project:** Customer Analytics & Revenue Retention Data Platform
- **Version:** 1.1
- **Status:** Design in progress

## 1. Purpose

Build a reusable, reliable, and idempotent ingestion pipeline that reads source files, validates customer records, loads valid records into PostgreSQL, and preserves rejected records for investigation.

The pipeline must provide:
- Data quality validation.
- Duplicate batch protection.
- Audit tracking.
- Rejected-record quarantine.
- Transaction safety.
- Failure handling and retry support.
- Traceability to the original source file.

## 2. Ingestion Architecture

```text
Source File
    |
    v
Source Reader
    |
    v
Duplicate Batch Check
    |
    +---- Duplicate / In Progress ----> Audit as skipped
    |
    v
Create Audit Record (running)
    |
    v
Schema Validation
    |
    +----------------------+
    |                      |
    v                      v
Valid Records        Rejected Records
    |                      |
    v                      v
raw.customers       audit.quarantined_records
    |                      |
    +-----------+----------+
                |
                v
        Update Audit Record
                |
                v
             succeeded
```

Existing source-reading and validation components will be reused rather than reimplemented.

## 3. Confirmed Design Decisions

### 3.1 Partial-success ingestion

The pipeline supports partial success.

For a batch containing 1,000 records:

| Outcome | Records |
|---|---:|
| Valid records inserted | 970 |
| Rejected records quarantined | 30 |
| Total processed | 1,000 |

All-rejected batches can also succeed if validation and quarantine processing complete successfully.

### 3.2 Audit status semantics

The audit table will support four statuses:

| Status | Meaning |
|---|---|
| `running` | An ingestion attempt has started |
| `succeeded` | Processing completed successfully, including any rejected records |
| `failed` | A technical or system failure prevented completion |
| `skipped` | Processing was intentionally not performed, such as for a duplicate batch |

A data validation issue alone does not make an ingestion attempt fail.

### 3.3 Duplicate batch identification

A batch is identified using:
- `source_name`
- `file_checksum` (SHA-256)

| Condition | Expected behavior |
|---|---|
| Same source and content, previously succeeded | Skip as duplicate |
| Same source but modified content | Process as a new batch |
| Different source with identical content | Process as a separate batch |
| Previous attempt failed | Allow retry |

Only successful batches prevent a normal retry.

### 3.4 Audit tracking for skipped attempts

Every ingestion attempt should be traceable, including skipped attempts.

When a duplicate is detected:
- Create an audit record.
- Set its status to `skipped`.
- Set its completion timestamp.
- Do not load customer or quarantine records again.
- Record why it was skipped.

We will introduce a separate `skip_reason` field rather than using `error_message` for normal duplicate information.

Possible reasons include:
- `already_ingested`
- `already_in_progress`

### 3.5 Concurrency-safe duplicate protection

Duplicate protection must work when multiple ingestion processes run simultaneously.

A Python-only duplicate check is insufficient. PostgreSQL must enforce the protection.

The database design will ensure that only one matching batch can be actively processed or successfully registered at a time. A competing attempt will be recorded as skipped.

If the active attempt fails, a subsequent retry must be allowed.

### 3.6 Source row traceability

Every quarantined record must retain its original position in the source file.

For CSV files, `source_row_number` represents the physical line number, including the header.

| CSV line | Record |
|---:|---|
| 1 | Header |
| 2 | First customer |
| 3 | Second customer |
| 4 | Third customer |

The first customer therefore has `source_row_number = 2`.

Equivalent position-tracking rules for XLSX and JSON will be finalized separately.

### 3.7 Quarantine record structure

We will store one quarantine record per rejected source record, regardless of how many validation issues it contains.

Each record preserves:
- Original record in `raw_record` (JSONB).
- All validation issues in `validation_issues` (JSONB array).
- Related `ingestion_id`.
- Original `source_row_number`.
- Rejection timestamp.

### 3.8 Quarantine immutability

Quarantine records are immutable during normal processing.

- Original rejected data will not be overwritten.
- Original validation results will not be overwritten.
- Corrected data must go through a new ingestion attempt.
- Each attempt will have its own audit history.

### 3.9 Atomic database loading

The following operations must happen in one transaction:

1. Insert valid records into `raw.customers`.
2. Insert rejected records into `audit.quarantined_records`.
3. Update audit counts.
4. Mark the audit record as `succeeded`.

If any operation fails, the entire transaction rolls back.

The audit record is then marked `failed` in a separate transaction.

This prevents partial loads and inconsistent audit information.

## 4. Transaction Lifecycle

### Transaction A: Register ingestion attempt

1. Calculate the source checksum.
2. Perform concurrency-safe duplicate registration.
3. If the batch is already successfully ingested or currently being processed, create a `skipped` audit record with its reason.
4. Otherwise, create a new audit record with status `running`.
5. Commit the audit record independently.

### Processing phase

Outside the final loading transaction:

1. Read the source file.
2. Load the configured schema.
3. Validate source structure.
4. Validate records.
5. Separate valid and rejected records.
6. Prepare quarantine records and their validation issues.

### Transaction B: Load and complete

1. Insert valid customer records.
2. Insert rejected records into quarantine.
3. Update `rows_read`, `rows_inserted`, and `rows_rejected`.
4. Set `completed_at`.
5. Mark the audit record as `succeeded`.
6. Commit.

### Failure handling

If Transaction B fails:

1. Roll back Transaction B.
2. Preserve the original audit attempt.
3. Update its status to `failed` in a separate transaction.
4. Store an appropriate error message.
5. Allow a later retry.

## 5. Proposed Quarantine Table

**Table:** `audit.quarantined_records`

| Column | Proposed type | Purpose |
|---|---|---|
| `quarantine_id` | UUID | Unique quarantine record identifier |
| `ingestion_id` | UUID | References the ingestion audit record |
| `source_row_number` | BIGINT | Original source position |
| `raw_record` | JSONB | Original rejected record |
| `validation_issues` | JSONB | All validation issues for the record |
| `rejected_at` | TIMESTAMPTZ | Rejection timestamp |

Proposed constraints:
- Primary key on `quarantine_id`.
- Foreign key to `audit.ingestion_runs(ingestion_id)`.
- Unique `(ingestion_id, source_row_number)`.
- Required fields must not be null.

## 6. Audit Table Changes

The existing `audit.ingestion_runs` table needs a schema update.

Proposed changes:

- Extend the status constraint to include `skipped`.
- Add a nullable `skip_reason` column.
- Keep `error_message` reserved for technical or system failures.
- Preserve existing audit records.

These changes must be implemented as a database migration or controlled `ALTER TABLE` script. The existing table must not be dropped or recreated.

## 7. Existing Components to Reuse

| Component | Location | Responsibility |
|---|---|---|
| Source reader | `ingestion/source_reader.py` | Read files and calculate checksums |
| Schema loader | `config/schema_loader.py` | Load and validate schema configuration |
| Schema definitions | `config/schemas/` | Dataset-specific rules |
| Validation engine | `validation/` | Validate records and separate valid/rejected data |
| Database connection | `config/database.py` | PostgreSQL connectivity |

New components will be added only after their responsibilities and interfaces are finalized.

## 8. Existing Database Objects

The following objects already exist:

- `raw.customers`
- `audit.ingestion_runs`
- `raw` schema
- `staging` schema
- `marts` schema
- `audit` schema

The database contains 7,043 customer records from one successful initial ingestion.

Existing records must be preserved. The initial ingestion notebook must not be rerun.

## 9. Remaining Design Work

Before implementation, finalize:

1. Exact PostgreSQL concurrency-control mechanism.
2. Source position tracking for XLSX and JSON.
3. Final quarantine table SQL and constraints.
4. Handling of abandoned `running` audit records.
5. Verification and treatment of the historical batch's checksum, which may not have been recorded.
6. Duplicate-attempt audit behavior and its database constraints.

## 10. Implementation Principles

- Reuse existing components instead of duplicating logic.
- Keep permanent implementation in Python modules, SQL files, and tests.
- Use notebooks for exploration and design validation, not production execution.
- Keep database setup and schema changes version-controlled.
- Test individual components and the complete ingestion lifecycle.
- Never silently discard rejected records.
- Never reinsert an already successful batch.
- Preserve audit and quarantine history.

**Design principle:** Every ingestion attempt must be traceable, every rejected record must be explainable, and every database load must be consistent.