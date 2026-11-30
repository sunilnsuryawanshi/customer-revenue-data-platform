
BEGIN;

-- ============================================================
-- 1. Current operational alert state
-- ============================================================

CREATE TABLE audit.operational_alerts (
    alert_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    deduplication_key VARCHAR(255) NOT NULL,

    category VARCHAR(60) NOT NULL,

    severity VARCHAR(20) NOT NULL,

    status VARCHAR(20) NOT NULL DEFAULT 'open',

    title VARCHAR(255) NOT NULL,

    description TEXT,

    source_name VARCHAR(100),

    ingestion_id UUID,

    snapshot_id UUID,

    first_occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    last_occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    occurrence_count INTEGER NOT NULL DEFAULT 1,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    acknowledged_at TIMESTAMPTZ,

    acknowledged_by VARCHAR(100),

    resolved_at TIMESTAMPTZ,

    resolved_by VARCHAR(100),

    closed_at TIMESTAMPTZ,

    closed_by VARCHAR(100),

    -- --------------------------------------------------------
    -- Relationships
    -- --------------------------------------------------------

    CONSTRAINT fk_operational_alert_ingestion
        FOREIGN KEY (ingestion_id)
        REFERENCES audit.ingestion_runs (ingestion_id)
        ON DELETE RESTRICT,

    CONSTRAINT fk_operational_alert_snapshot
        FOREIGN KEY (snapshot_id)
        REFERENCES audit.ingestion_snapshots (snapshot_id)
        ON DELETE RESTRICT,

    -- --------------------------------------------------------
    -- Validation constraints
    -- --------------------------------------------------------

    CONSTRAINT chk_operational_alert_category
        CHECK (
            category IN (
                'ingestion_failure',
                'max_retries_exhausted',
                'lease_expired',
                'recovery_exhausted',
                'snapshot_deletion_failure',
                'database_unavailable',
                'quarantine_threshold_exceeded'
            )
        ),

    CONSTRAINT chk_operational_alert_severity
        CHECK (
            severity IN (
                'info',
                'warning',
                'critical'
            )
        ),

    CONSTRAINT chk_operational_alert_status
        CHECK (
            status IN (
                'open',
                'acknowledged',
                'resolved',
                'closed'
            )
        ),

    CONSTRAINT chk_operational_alert_deduplication_key
        CHECK (BTRIM(deduplication_key) <> ''),

    CONSTRAINT chk_operational_alert_title
        CHECK (BTRIM(title) <> ''),

    CONSTRAINT chk_operational_alert_occurrence_count
        CHECK (occurrence_count >= 1),

    CONSTRAINT chk_operational_alert_timestamps
        CHECK (
            first_occurred_at <= last_occurred_at
            AND created_at <= updated_at
            AND last_occurred_at <= updated_at
        ),

    CONSTRAINT chk_operational_alert_acknowledgement
        CHECK (
            (
                acknowledged_at IS NULL
                AND acknowledged_by IS NULL
            )
            OR
            (
                acknowledged_at IS NOT NULL
                AND acknowledged_by IS NOT NULL
                AND BTRIM(acknowledged_by) <> ''
            )
        ),

    CONSTRAINT chk_operational_alert_resolution
        CHECK (
            (
                resolved_at IS NULL
                AND resolved_by IS NULL
            )
            OR
            (
                resolved_at IS NOT NULL
                AND resolved_by IS NOT NULL
                AND BTRIM(resolved_by) <> ''
            )
        ),

    CONSTRAINT chk_operational_alert_closure
        CHECK (
            (
                closed_at IS NULL
                AND closed_by IS NULL
            )
            OR
            (
                closed_at IS NOT NULL
                AND closed_by IS NOT NULL
                AND BTRIM(closed_by) <> ''
            )
        ),

    CONSTRAINT chk_operational_alert_lifecycle
        CHECK (
            (
                status = 'open'
                AND acknowledged_at IS NULL
                AND resolved_at IS NULL
                AND closed_at IS NULL
            )
            OR
            (
                status = 'acknowledged'
                AND acknowledged_at IS NOT NULL
                AND resolved_at IS NULL
                AND closed_at IS NULL
            )
            OR
            (
                status = 'resolved'
                AND resolved_at IS NOT NULL
                AND closed_at IS NULL
            )
            OR
            (
                status = 'closed'
                AND resolved_at IS NOT NULL
                AND closed_at IS NOT NULL
            )
        )
);

-- Only one open or acknowledged alert for a deduplication key.
CREATE UNIQUE INDEX uq_operational_alert_active_deduplication
    ON audit.operational_alerts (deduplication_key)
    WHERE status IN ('open', 'acknowledged');

-- Find alerts by current status and severity.
CREATE INDEX idx_operational_alerts_status_severity
    ON audit.operational_alerts (status, severity);

-- Find alerts associated with an ingestion attempt.
CREATE INDEX idx_operational_alerts_ingestion_id
    ON audit.operational_alerts (ingestion_id)
    WHERE ingestion_id IS NOT NULL;

-- Find alerts associated with a snapshot.
CREATE INDEX idx_operational_alerts_snapshot_id
    ON audit.operational_alerts (snapshot_id)
    WHERE snapshot_id IS NOT NULL;


-- ============================================================
-- 2. Immutable operational alert event history
-- ============================================================

CREATE TABLE audit.operational_alert_events (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    alert_id UUID NOT NULL,

    event_type VARCHAR(30) NOT NULL,

    previous_status VARCHAR(20),

    new_status VARCHAR(20) NOT NULL,

    actor_type VARCHAR(20) NOT NULL,

    actor_id VARCHAR(100) NOT NULL,

    event_details JSONB NOT NULL DEFAULT '{}'::JSONB,

    occurred_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- --------------------------------------------------------
    -- Relationships
    -- --------------------------------------------------------

    CONSTRAINT fk_operational_alert_event
        FOREIGN KEY (alert_id)
        REFERENCES audit.operational_alerts (alert_id)
        ON DELETE RESTRICT,

    -- --------------------------------------------------------
    -- Validation constraints
    -- --------------------------------------------------------

    CONSTRAINT chk_operational_alert_event_type
        CHECK (
            event_type IN (
                'created',
                'occurrence_updated',
                'acknowledged',
                'resolved',
                'closed'
            )
        ),

    CONSTRAINT chk_operational_alert_event_previous_status
        CHECK (
            previous_status IS NULL
            OR previous_status IN (
                'open',
                'acknowledged',
                'resolved',
                'closed'
            )
        ),

    CONSTRAINT chk_operational_alert_event_new_status
        CHECK (
            new_status IN (
                'open',
                'acknowledged',
                'resolved',
                'closed'
            )
        ),

    CONSTRAINT chk_operational_alert_event_actor_type
        CHECK (
            actor_type IN (
                'system',
                'operator'
            )
        ),

    CONSTRAINT chk_operational_alert_event_actor_id
        CHECK (BTRIM(actor_id) <> ''),

    CONSTRAINT chk_operational_alert_event_details
        CHECK (jsonb_typeof(event_details) = 'object'),


    CONSTRAINT chk_operational_alert_event_transition
        CHECK (
            (
                event_type = 'created'
                AND previous_status IS NULL
                AND new_status = 'open'
            )
            OR
            (
                event_type = 'occurrence_updated'
                AND previous_status IN ('open', 'acknowledged')
                AND new_status = previous_status
            )
            OR
            (
                event_type = 'acknowledged'
                AND previous_status = 'open'
                AND new_status = 'acknowledged'
            )
            OR
            (
                event_type = 'resolved'
                AND previous_status IN ('open', 'acknowledged')
                AND new_status = 'resolved'
            )
            OR
            (
                event_type = 'closed'
                AND previous_status = 'resolved'
                AND new_status = 'closed'
            )
        )

);

-- Efficiently retrieve an alert's event history.
CREATE INDEX idx_operational_alert_events_alert_id
    ON audit.operational_alert_events (alert_id, occurred_at);

COMMIT;
