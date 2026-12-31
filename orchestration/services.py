from pathlib import Path
from uuid import UUID

from config.config_loader import load_config_bundle
from ingestion.source_discovery import SourceDiscovery
from ingestion.ingestion_service import IngestionService
from ingestion.retry_manager import RetryManager
from ingestion.snapshot_recovery import SnapshotRecoveryService
from ingestion.snapshot_registration import SnapshotRegistrationService

def discover_source_files(
    manual_file_name: str | None = None,
) -> list[dict]:
    """
    Discover eligible files using the configured source definition.

    Returns filenames for the orchestration layer.
    """

    config_bundle = load_config_bundle()

    discovery = SourceDiscovery(
        source_config=config_bundle.source.data,
        min_file_age_seconds=60,
    )

    discovered_files = discovery.discover(
        manual_file_name=manual_file_name,
    )

    return [
        {"file_name": source_path.name}
        for source_path in discovered_files
    ]

    
def ingest_file(source_path: Path, worker_id: str) -> dict:
    """
    Register a source file and process its registered ingestion.

    Registration and processing use the same worker identity.
    """

    source_path = Path(source_path).expanduser().resolve(strict=True)

    if not source_path.is_file():
        raise ValueError(f"Source path is not a regular file: {source_path}")

    registration = SnapshotRegistrationService().register(
        source_path=source_path,
        worker_id=worker_id,
    )

    registration_result = {
        "ingestion_id": str(registration.ingestion_id),
        "status": registration.status,
        "snapshot_id": (
            str(registration.snapshot_id)
            if registration.snapshot_id is not None
            else None
        ),
        "storage_path": (
            str(registration.storage_path)
            if registration.storage_path is not None
            else None
        ),
        "skip_reason": registration.skip_reason,
    }

    if registration.status != "available":
        return {
            "registration": registration_result,
            "ingestion": None,
        }

    ingestion = IngestionService().process(
        ingestion_id=UUID(str(registration.ingestion_id)),
        worker_id=worker_id,
        lease_generation=1,
    )

    return {
        "registration": registration_result,
        "ingestion": {
            "ingestion_id": str(ingestion.ingestion_id),
            "status": ingestion.status,
            "rows_read": ingestion.rows_read,
            "rows_inserted": ingestion.rows_inserted,
            "rows_rejected": ingestion.rows_rejected,
        },
    }




def dispatch_retries(
    worker_id: str,
    batch_size: int = 10,
) -> dict:
    """
    Create due retry attempts and execute each assigned attempt independently.

    RetryManager owns retry scheduling and failure handling.
    Each dispatched attempt is executed using its assigned worker
    identity and lease generation.
    """

    config_bundle = load_config_bundle()

    retry_manager = RetryManager()

    dispatches = retry_manager.create_due_retries(
        worker_id=worker_id,
        config_bundle=config_bundle,
        batch_size=batch_size,
    )

    ingestion_service = IngestionService()

    results = []

    summary = {
        "total_dispatched": len(dispatches),
        "executed": 0,
        "succeeded": 0,
        "failed": 0,
        "skipped": 0,
    }

    for dispatch in dispatches:
        item = {
            "ingestion_id": str(dispatch.ingestion_id),
            "retry_of_ingestion_id": str(dispatch.retry_of_ingestion_id),
            "correlation_id": str(dispatch.correlation_id),
            "snapshot_id": str(dispatch.snapshot_id),
            "attempt_number": dispatch.attempt_number,
            "status": dispatch.status,
            "worker_id": dispatch.worker_id,
            "lease_generation": dispatch.lease_generation,
            "ingestion": None,
        }

        if dispatch.status == "skipped":
            summary["skipped"] += 1

        elif (
            dispatch.status == "running"
            and dispatch.worker_id is not None
            and dispatch.lease_generation is not None
        ):
            summary["executed"] += 1

            try:
                ingestion = ingestion_service.process(
                    ingestion_id=dispatch.ingestion_id,
                    worker_id=dispatch.worker_id,
                    lease_generation=dispatch.lease_generation,
                )

                item["ingestion"] = {
                    "status": ingestion.status,
                    "rows_read": ingestion.rows_read,
                    "rows_inserted": ingestion.rows_inserted,
                    "rows_rejected": ingestion.rows_rejected,
                }

                summary["succeeded"] += 1

            except Exception as exc:
                item["ingestion"] = {
                    "status": "failed",
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                }

                summary["failed"] += 1

        else:
            item["ingestion"] = {
                "status": "not_executed",
                "reason": "Invalid dispatch state or missing worker lease.",
            }

        results.append(item)

    return {
        "summary": summary,
        "dispatches": results,
    }




def recover_snapshots(worker_id: str):
    """
    Recover pending or interrupted snapshot registrations.
    """

    recovery_service = SnapshotRecoveryService()

    return recovery_service.recover_pending_snapshots(
        worker_id=worker_id,
    )