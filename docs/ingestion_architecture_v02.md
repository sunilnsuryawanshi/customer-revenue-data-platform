# Customer Analytics & Revenue Retention Data Platform
## Ingestion Architecture — Final Design Specification

- **Version:** 2.0
- **Status:** Finalized — Ready for Implementation
- **Architecture:** Python-based ingestion with PostgreSQL, local filesystem storage and configuration-driven validation.

---

# 1. Project scope and design principles

The ingestion system processes customer source files and loads them into PostgreSQL while maintaining data quality, auditability, reproducibility and recovery capabilities.

### Technology decisions

- Python and Pandas: source reading, validation and processing.
- PostgreSQL: raw data, quarantine, audit and operational metadata.
- SQLAlchemy and psycopg: database connectivity.
- YAML: application, source and operational configuration.
- Pydantic Settings: configuration loading and validation.
- Local filesystem: immutable source snapshots and application logs.
- pytest: automated testing.
- Airflow 3: future workflow orchestration integration.
- Docker: PostgreSQL environment.

### Design principles

1. Preserve original source data.
2. Never silently overwrite historical ingestion attempts.
3. Make ingestion idempotent.
4. Protect against concurrent execution.
5. Maintain atomic database loading.
6. Make retries reproducible.
7. Recover safely from process and infrastructure failures.
8. Maintain traceability from source records to database records.
9. Separate application logs, ingestion audits and operational alerts.
10. Implement only the infrastructure needed for the current project.

The source dataset is a customer-level snapshot, not a historical event stream. Any simulated incremental batches must be explicitly identified as synthetic.

# 2. Final ingestion architecture

The system consists of these components:

| Component | Responsibility |
|---|---|
| SourceReader | Reads CSV, XLSX and JSON sources |
| SnapshotManager | Creates, verifies and manages immutable snapshots |
| ConfigurationManager | Loads and validates versioned configuration |
| SchemaLoader | Loads YAML validation schemas |
| Validator | Performs configuration-driven validation |
| IngestionRegistrar | Registers ingestion attempts and handles duplicates |
| IngestionOrchestrator | Coordinates the complete workflow |
| RetryPolicy | Classifies errors and determines retry eligibility |
| DatabaseLoader | Performs atomic raw and quarantine loading |
| WorkerLeaseManager | Manages worker ownership and heartbeats |
| RecoveryManager | Handles abandoned attempts and snapshot recovery |
| AuditManager | Maintains ingestion and recovery audit information |
| LoggingManager | Produces structured application logs |
| AlertManager | Maintains operational alerts |

Components should have independent responsibilities and testable interfaces.

The ingestion pipeline must remain independent of Airflow. Airflow will eventually invoke the ingestion service and manage scheduling, rather than containing the business logic itself.

# 3. Final ingestion workflow

1. Receive the source file.
2. Validate the requested source configuration.
3. Create a temporary immutable snapshot.
4. Calculate and verify its SHA256 checksum.
5. Create a durable staging manifest.
6. Attempt database registration using `(source_name, file_checksum)` as the batch identity.
7. If an identical running or successful batch exists, create a separate skipped audit record and clean up the unnecessary temporary snapshot.
8. Otherwise, register the ingestion attempt, snapshot metadata, snapshot usage and worker lease in one PostgreSQL transaction.
9. Atomically move the temporary snapshot into permanent storage.
10. Verify the permanent snapshot.
11. Mark snapshot status `available`.
12. Read the snapshot.
13. Perform schema-driven validation.
14. Separate valid and rejected records.
15. Load valid records into `raw.customers`.
16. Load rejected records into `audit.quarantined_records`.
17. Update counts and ingestion status in the same transaction.
18. Commit the complete transaction.
19. Release worker ownership and preserve audit history.

Ingestion cannot start before both audit registration and snapshot availability are confirmed.

# 4. Database architecture

The final proposed audit and data tables are:

| Table | Responsibility |
|---|---|
| `raw.customers` | Original source customer records |
| `audit.ingestion_runs` | Permanent ingestion attempt history |
| `audit.quarantined_records` | Rejected records and validation issues |
| `audit.ingestion_snapshots` | Physical snapshot metadata and lifecycle |
| `audit.ingestion_snapshot_usage` | Snapshot-to-ingestion relationships |
| `audit.ingestion_leases` | Worker ownership and lease information |
| `audit.snapshot_recovery_logs` | Snapshot recovery history |
| `audit.snapshot_recovery_actions` | Manual recovery actions |
| `audit.operational_alerts` | Current operational alert state |
| `audit.operational_alert_events` | Immutable alert transition history |

## 4.1 Ingestion audit fields

Retain existing fields and add the following:

- `correlation_id`
- `retry_of_ingestion_id`
- `attempt_number`
- `worker_id`
- `last_activity_at`
- `skip_reason`
- `error_code`
- `configuration_version`
- `configuration_checksum`
- `next_retry_at`

Existing fields such as `started_at`, `completed_at`, `status`, `rows_read`, `rows_inserted`, `rows_rejected` and `error_message` remain.

### Audit statuses

| Status | Meaning |
|---|---|
| `running` | Processing is active |
| `succeeded` | Processing completed successfully |
| `failed` | Technical or system failure |
| `skipped` | Duplicate or intentionally skipped request |

Database constraints:

- `running` requires `completed_at IS NULL`.
- Terminal statuses require `completed_at IS NOT NULL`.
- `skipped` requires a non-empty `skip_reason`.
- Other statuses must not have `skip_reason`.
- Record counts cannot be negative.
- `file_checksum` is mandatory for registered source ingestions.

The historical checksum already backfilled for the existing batch must be retained.

## 4.2 Duplicate protection

Keep the existing partial unique index on:

`(source_name, file_checksum)`

It applies to `running` and `succeeded` ingestion attempts.

PostgreSQL is the final concurrency authority.

If a duplicate registration fails:

1. Roll back the failed registration transaction.
2. Check whether an active or successful batch still exists.
3. If it does, create a `skipped` attempt in a separate transaction.
4. If the blocking attempt has meanwhile become failed, retry registration instead of incorrectly recording a skip.

Never classify every database integrity error as a duplicate.

## 4.3 Retry relationship

`retry_of_ingestion_id` references the immediately preceding failed attempt.

`correlation_id` remains constant throughout one retry chain.

An independent new request receives a new correlation ID, even if it contains identical data.

# 5. Immutable snapshot architecture

Snapshots are stored locally, outside the Git repository.

Suggested structure:

    storage/
        ingestion_snapshots/
            .staging/
                <operation_id>/
                    source_file
                    manifest.json
            <snapshot_id>/
                source_file

Temporary and permanent locations must reside on the same filesystem to support atomic rename.

### Snapshot lifecycle

| Status | Meaning |
|---|---|
| `registration_pending` | Registration or finalization incomplete |
| `available` | Verified and ready for ingestion |
| `pending_deletion` | Approved for deletion; new usage blocked |
| `deleted` | Physical deletion confirmed |
| `deletion_failed` | Cleanup encountered an error |
| `manual_intervention_required` | Automatic recovery exhausted |

### Snapshot metadata

`audit.ingestion_snapshots` should track:

- `snapshot_id`
- `source_name`
- `source_file_name`
- `file_format`
- `storage_path`
- `file_checksum`
- `file_size_bytes`
- `status`
- `created_at`
- `retention_until`
- `manual_hold`
- `recovery_attempts`
- `last_recovery_at`
- `next_recovery_at`
- `last_recovery_error`
- Recovery ownership and lease information where required.

### Snapshot usage relationship

One physical snapshot is reused by multiple ingestion attempts in the same retry chain.

Each ingestion attempt references exactly one snapshot.

The relationship table should enforce one snapshot reference per ingestion attempt, while allowing multiple attempts to reference the same snapshot.

Historical relationship records remain available after physical file deletion.

### Snapshot integrity

- Calculate SHA256 from the exact snapshot.
- Verify before processing and every retry.
- Never modify a permanent snapshot.
- Use generated storage paths.
- Never trust arbitrary source-file paths.
- Detect missing or corrupted snapshots.
- Never silently replace a snapshot.

# 6. Source record traceability

The quarantine table retains:

- `source_row_number`
- `source_location JSONB`
- `raw_record JSONB`
- `validation_issues JSONB`
- `schema_name`
- `schema_version`

### CSV

Preserve:
- Logical record number, including the header.
- Physical starting line number, including quoted embedded newlines.

### XLSX

Preserve:
- Selected worksheet name.
- Actual worksheet row number.
- Configured header row.

One selected worksheet per ingestion initially.

### JSON

Support one configured record array per ingestion.

Preserve:
- Configured record path.
- One-based array position.

JSON records must be objects because the existing quarantine record contract requires an object.

### Common source location structure

    {
      "format": "csv",
      "record_number": 15,
      "location": {
        "logical_record_number": 15,
        "physical_start_line": 18
      }
    }

`source_row_number` is a positive, one-based record identifier whose exact meaning depends on the source format.

`source_location` contains the original format-specific coordinates.

# 7. Atomic database loading

This is a mandatory data-integrity rule.

The following operations must belong to one PostgreSQL transaction:

1. Insert valid records into `raw.customers`.
2. Insert rejected records into `audit.quarantined_records`.
3. Update ingestion counts.
4. Verify current worker ownership and fencing token.
5. Set ingestion status to `succeeded`.
6. Commit everything together.

If any operation fails, roll back all loading changes.

Failure recording occurs in a separate transaction after rollback.

If PostgreSQL remains unavailable, the audit attempt may temporarily remain `running`; lease recovery handles it later.

### Partial-success semantics

`succeeded` means processing completed successfully, not that every source record passed validation.

Example:

| Metric | Value |
|---|---:|
| Rows read | 1,000 |
| Rows inserted | 970 |
| Rows rejected | 30 |
| Status | succeeded |

An all-rejected batch can also succeed:

| Metric | Value |
|---|---:|
| Rows read | 1,000 |
| Rows inserted | 0 |
| Rows rejected | 1,000 |
| Status | succeeded |

Validation failures do not automatically trigger technical retries.

# 8. Worker ownership and fencing

Use a separate `audit.ingestion_leases` table.

Fields:

- `ingestion_id`
- `worker_id`
- `lease_generation`
- `last_activity_at`
- `lease_expires_at`
- `status`

### Initial operational defaults

| Setting | Initial value |
|---|---:|
| Heartbeat interval | 30 seconds |
| Lease duration | 5 minutes |
| Recovery polling interval | 30 seconds |

These values remain configurable and should be tuned after integration testing.

### Lease rules

- Heartbeats use a separate database connection.
- Database time determines lease expiration.
- A worker cannot renew an already expired lease.
- Every state-changing commit verifies worker ID and fencing token.
- Lease generation increases when ownership is revoked.
- Old workers cannot commit with outdated generations.

### Critical transaction rule

Do not hold the lease row lock throughout the entire data-loading transaction.

At finalization:

1. Acquire the lease row lock.
2. Verify worker identity, generation and expiration using PostgreSQL's current wall-clock time.
3. Update ingestion status to `succeeded`.
4. Commit the data and audit changes together.

Recovery follows the same locking protocol.

This ensures either the loader commits successfully before recovery takes ownership, or recovery revokes ownership and the loader rolls back.

# 9. Retry architecture

The RetryPolicy is independent and reusable.

The Orchestrator executes and schedules retries.

Individual components report errors without implementing their own retry mechanisms.

### Retry defaults

- Maximum automatic retries: 3.
- Maximum total attempts: 4, including the initial attempt.
- Initial delays: 5, 10 and 20 seconds.
- Exponential backoff with jitter.
- All parameters configurable.

### Automatic retry eligibility

Retry potentially temporary technical failures:

- Temporary database connection errors.
- Temporary network interruptions.
- Temporary database unavailability.
- Other explicitly classified transient infrastructure failures.

Do not automatically retry:

- Invalid file formats.
- Missing required columns.
- Invalid schema configuration.
- Programming or validation logic bugs.
- Ordinary validation rejections.
- Missing or corrupted source snapshots.

### Retry rules

- Every retry creates a new `ingestion_id`.
- Every retry reuses the original snapshot.
- Every retry retains the original configuration and schema versions.
- Previous failed attempts remain unchanged.
- Authorized manual retries are separately audited.

The application owns business retry decisions. Airflow will eventually schedule execution, not create a competing retry mechanism.

# 10. Snapshot retention and cleanup

Initial retention policy:

| Snapshot outcome | Policy |
|---|---|
| Successful ingestion | 30 days |
| Failed ingestion | Retain throughout eligible retries and investigation |
| Skipped duplicate | Delete unnecessary temporary snapshot after skip registration |
| Manual investigation | Retain while manual hold exists |

A snapshot can be deleted only when:

- Retention has expired.
- No active ingestion uses it.
- No scheduled or eligible retry depends on it.
- No manual investigation hold exists.

### Cleanup sequence

1. Lock snapshot metadata.
2. Confirm deletion eligibility.
3. Change status to `pending_deletion`.
4. Commit that state transition.
5. Delete the physical file.
6. Mark status `deleted`.
7. If deletion fails, record `deletion_failed`.

If the file is already missing during recovery, treat physical deletion as successful.

Do not hold a database transaction open throughout a potentially slow filesystem operation.

Cleanup is idempotent and recoverable.

# 11. Recovery architecture

RecoveryManager handles:

- Incomplete snapshot registration.
- Abandoned temporary files.
- Expired ingestion leases.
- Incomplete snapshot deletion.
- Snapshot checksum failures.
- Failed filesystem operations.
- Recovery worker crashes.

### Recovery configuration

- Maximum automatic recovery attempts: 5.
- Exponential backoff with jitter.
- Recovery worker identity.
- Database-backed recovery ownership.
- Row-level locking.
- Recovery attempt history.

### Recovery log table

`audit.snapshot_recovery_logs` preserves:

- `recovery_id`
- `snapshot_id`
- `recovery_worker_id`
- `attempt_number`
- `started_at`
- `completed_at`
- `status`
- `error_message`

Statuses:

- `running`
- `succeeded`
- `failed`
- `skipped`

Terminal statuses require `completed_at`.

Completed recovery history is immutable during normal operations.

After recovery attempts are exhausted, set the snapshot to `manual_intervention_required`.

Never automatically delete a snapshot merely because recovery attempts are exhausted.

### Manual actions

Authorized administrators or operators may:

- `resume_recovery`
- `extend_retry_limit`
- `mark_resolved`

Every manual action records operator identity, timestamp, reason and action.

Previous recovery history is never overwritten.

# 12. Configuration management

Use three configuration categories:

1. Application configuration.
2. Source configuration.
3. Operational configuration.

### Configuration precedence

1. Environment variables override YAML.
2. YAML provides defaults.
3. Pydantic validates the final configuration.

Invalid or missing required configuration prevents startup.

### Versioning

- Configuration versions are immutable.
- Every change creates a new version.
- Every ingestion stores configuration version and SHA256 checksum.
- Historical configuration artifacts remain available.
- Retries reuse the original configuration.

Secrets must never be included in historical configuration artifacts or application logs.

Record secret references or version identifiers where necessary, not secret values.

# 13. Logging and operational alerts

### Application logging

Use Python's standard logging framework and structured JSON output.

Include:
- `ingestion_id`
- `correlation_id`
- `worker_id`
- `snapshot_id`
- Event type
- Log level
- Timestamp
- Error type
- Message

Never log credentials or sensitive customer information.

Use stdout as the primary output. Local rotating file logging can be enabled for development or single-host operation.

Initial log retention: 30 days.

For multiple workers, avoid having independent processes rotate the same file.

### Operational alerts

Use `audit.operational_alerts` for current alert state and `audit.operational_alert_events` for immutable transition history.

Alert statuses:

- `open`
- `acknowledged`
- `resolved`
- `closed`

Alert categories include:
- Ingestion failure.
- Maximum retries exhausted.
- Worker lease expired.
- Snapshot recovery exhausted.
- Snapshot deletion failure.
- Database unavailable.
- Quarantine threshold exceeded.

Use deduplication keys to avoid repeated identical alerts.

Initial quarantine thresholds:
- Warning: rejected percentage exceeds 10%.
- Critical: rejected percentage exceeds 50%.
- Apply a minimum record-count threshold of 100 to avoid noisy alerts on tiny files.

These thresholds are configurable and generate alerts, not automatic ingestion failures.

If PostgreSQL is unavailable, preserve alert information in local structured logs and retry persistence when connectivity returns.

# 14. Integrated failure-handling decisions

All reviewed failure scenarios follow these rules:

| Scenario | Final behaviour |
|---|---|
| Database failure during loading | Roll back complete loading transaction |
| Application crash during loading | Database rollback and lease recovery |
| Crash after successful commit | Inspect persisted status; never blindly retry |
| Simultaneous duplicate requests | Unique index determines the winner |
| Missing or corrupted snapshot | Stop processing and alert |
| All records rejected | Commit quarantine and mark succeeded |
| Crash during snapshot creation | Recover or clean incomplete staging file |
| Database unavailable during registration | Do not start ingestion; retain recoverable staging data |
| Crash during snapshot deletion | Resume idempotent cleanup |
| Lease expiration during loading | Fencing and transaction coordination prevent stale commits |
| Recovery worker crash | Resume recovery with separate logs and locking |
| Filesystem finalization failure | Keep registration pending until safely finalized or recovered |

# 15. Implementation sequence

Implement incrementally in this order.

**Phase 1 — Database foundation**
- Review existing database objects.
- Add additive SQL migrations.
- Finalize audit constraints.
- Create snapshot, usage and lease tables.
- Add quarantine source location.
- Add recovery and alert tables.
- Verify indexes and foreign keys.

**Phase 2 — Configuration and snapshot management**
- Implement configuration versioning.
- Implement immutable snapshot creation.
- Implement checksum verification.
- Implement staging manifests and filesystem recovery.
- Implement retention and cleanup.

**Phase 3 — Ingestion registration**
- Implement IngestionRegistrar.
- Implement concurrency-safe duplicate detection.
- Implement skipped attempt creation.
- Implement retry relationship tracking.

**Phase 4 — Worker management**
- Implement heartbeat and leases.
- Implement fencing tokens.
- Test ownership and expiration behaviour.

**Phase 5 — Ingestion pipeline**
- Implement source record location tracking.
- Integrate schema loading and validation.
- Implement atomic DatabaseLoader.
- Integrate quarantine and audit updates.

**Phase 6 — Retry and recovery**
- Implement RetryPolicy.
- Implement IngestionOrchestrator.
- Implement snapshot recovery.
- Implement recovery history and manual actions.

**Phase 7 — Monitoring**
- Implement structured logging.
- Implement operational alerts.
- Implement log rotation and retention.

**Phase 8 — Integration testing**
- Normal ingestion.
- Partial-success ingestion.
- All-rejected ingestion.
- Duplicate registration.
- Concurrent ingestion requests.
- Database interruption.
- Worker crash.
- Lease expiration.
- Retry chains.
- Snapshot corruption.
- Snapshot cleanup.
- Recovery interruption.
- Configuration reproducibility.

# 16. Final architectural boundaries

The following are deliberately outside the initial implementation scope:

- Amazon S3 or external object storage.
- Kubernetes.
- Distributed message brokers.
- Microservices.
- Multi-host distributed filesystem support.
- External email notification platforms.
- Complex distributed transaction infrastructure.

The architecture should provide clean extension points for future growth without introducing those dependencies now.

The existing raw customer data must never be deleted or overwritten during implementation.

Existing executed SQL scripts must remain unchanged. All schema evolution must use new additive migration scripts.

The existing one-time ingestion notebook must not be rerun.

---

# Final design status

**Design is finalized and approved for implementation.**

The design establishes the database model, component responsibilities, source traceability, immutable snapshots, transaction boundaries, concurrency controls, retries, recovery, configuration, logging and operational monitoring.

Implementation should proceed phase by phase with tests and verification at each stage.