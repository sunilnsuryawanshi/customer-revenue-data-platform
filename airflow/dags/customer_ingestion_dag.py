
import hashlib
import json
import os
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.python import PythonOperator


PROJECT_ROOT = Path("/opt/airflow/project")
APP_PYTHON = Path("/opt/airflow/app-venv/bin/python")

INCOMING_DIR = PROJECT_ROOT / "data" / "incoming"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
DUPLICATES_DIR = PROCESSED_DIR / "duplicates"


def calculate_checksum(file_path: Path) -> str:
    """Calculate the SHA-256 checksum of a file."""

    digest = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)

    return digest.hexdigest()


def discover_incoming_files(**context) -> list[dict]:
    """
    Discover eligible incoming files through the shared
    application discovery service.

    Airflow delegates discovery to the application CLI,
    avoiding duplicated discovery logic.
    """

    dag_run = context.get("dag_run")
    run_config = dag_run.conf if dag_run and dag_run.conf else {}

    manual_file_name = run_config.get("file_name")

    command = [
        str(APP_PYTHON),
        "-m",
        "orchestration.cli",
        "discover-files",
    ]

    if manual_file_name is not None:
        command.extend([
            "--file-name",
            manual_file_name,
        ])

    environment = os.environ.copy()
    environment["PYTHONUNBUFFERED"] = "1"

    completed = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    if completed.returncode != 0:
        raise AirflowException(
            "Source discovery CLI failed. "
            f"Exit code: {completed.returncode}. "
            f"Error: {completed.stderr[-4000:]}"
        )

    try:
        output = json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        raise AirflowException(
            "Source discovery CLI did not return valid JSON. "
            f"Output: {completed.stdout[-2000:]}"
        ) from exc

    if output.get("operation") != "discover-files":
        raise AirflowException(
            "Unexpected operation returned by discovery CLI."
        )

    discovered_files = output.get("result")

    if not isinstance(discovered_files, list):
        raise AirflowException(
            "Discovery CLI returned an invalid file list."
        )

    return discovered_files

def validate_incoming_file(file_name: str) -> Path:
    """Resolve a filename and ensure it belongs to incoming."""

    if (
        not file_name
        or Path(file_name).name != file_name
        or "/" in file_name
        or "\\" in file_name
    ):
        raise AirflowException("Invalid incoming filename.")

    incoming_root = INCOMING_DIR.resolve()
    source_path = (incoming_root / file_name).resolve(strict=True)

    try:
        source_path.relative_to(incoming_root)
    except ValueError as exc:
        raise AirflowException(
            "Source file must belong to the incoming directory."
        ) from exc

    if not source_path.is_file():
        raise AirflowException("Source path is not a regular file.")

    return source_path

def archive_file(
    source_path: Path,
    ingestion_id: str,
    duplicate: bool,
    expected_checksum: str,
) -> Path:
    """
    Archive a source file using a verified copy-and-delete operation.

    The original is deleted only after the archive copy is verified.
    """

    source_path = validate_incoming_file(source_path.name)

    current_checksum = calculate_checksum(source_path)

    if current_checksum != expected_checksum:
        raise AirflowException(
            "Incoming file changed during ingestion. "
            "Original file has been retained."
        )

    archive_id = str(UUID(ingestion_id))

    archive_root = (
        DUPLICATES_DIR if duplicate else PROCESSED_DIR
    )

    destination_directory = archive_root / archive_id

    destination_directory.mkdir(
        parents=True,
        exist_ok=False,
    )

    destination_path = destination_directory / source_path.name

    temporary_path = (
        destination_directory / f".{source_path.name}.{uuid4().hex}.tmp"
    )

    try:
        shutil.copy2(source_path, temporary_path)

        with temporary_path.open("rb+") as file:
            file.flush()
            os.fsync(file.fileno())

        copied_checksum = calculate_checksum(temporary_path)

        if copied_checksum != expected_checksum:
            raise AirflowException(
                "Archive checksum verification failed."
            )

        os.replace(temporary_path, destination_path)

        archived_checksum = calculate_checksum(destination_path)

        if archived_checksum != expected_checksum:
            raise AirflowException(
                "Final archive checksum verification failed."
            )

        # Verify again before deleting the original.
        if calculate_checksum(source_path) != expected_checksum:
            raise AirflowException(
                "Incoming file changed before archival completed."
            )

        source_path.unlink()

        return destination_path

    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise


def process_and_archive_file(
    file_name: str,
    **context,
) -> dict:
    """Execute ingestion and archive the file after a confirmed outcome."""

    source_path = validate_incoming_file(file_name)

    original_checksum = calculate_checksum(source_path)

    worker_id = f"airflow:customer-ingestion:{uuid4().hex}"

    command = [
        str(APP_PYTHON),
        "-m",
        "orchestration.cli",
        "ingest-file",
        "--source-path",
        str(source_path),
        "--worker-id",
        worker_id,
    ]

    environment = os.environ.copy()
    environment["PYTHONUNBUFFERED"] = "1"

    completed = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    if completed.returncode != 0:
        raise AirflowException(
            "Ingestion CLI failed. "
            f"Exit code: {completed.returncode}. "
            f"Error: {completed.stderr[-4000:]}"
        )

    try:
        output = json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        raise AirflowException(
            "Ingestion CLI did not return valid JSON. "
            f"Output: {completed.stdout[-2000:]}"
        ) from exc

    result = output.get("result", {})
    registration = result.get("registration", {})

    registration_status = registration.get("status")
    ingestion_id = registration.get("ingestion_id")

    if not ingestion_id:
        raise AirflowException(
            "Ingestion result does not contain an ingestion ID."
        )

    if registration_status == "available":
        ingestion = result.get("ingestion")

        if not ingestion or ingestion.get("status") != "succeeded":
            raise AirflowException(
                "Registration succeeded, but ingestion "
                "was not confirmed successful."
            )

        duplicate = False

    elif registration_status == "skipped":
        duplicate = True

    else:
        raise AirflowException(
            f"Unexpected registration status: {registration_status}"
        )

    destination_path = archive_file(
        source_path=source_path,
        ingestion_id=ingestion_id,
        duplicate=duplicate,
        expected_checksum=original_checksum,
    )

    return {
        "file_name": file_name,
        "ingestion_id": ingestion_id,
        "registration_status": registration_status,
        "ingestion_status": (
            result.get("ingestion", {}).get("status")
            if result.get("ingestion")
            else None
        ),
        "archive_type": (
            "duplicate" if duplicate else "processed"
        ),
        "archive_path": str(destination_path),
    }


with DAG(
    dag_id="customer_ingestion_pipeline",
    description="Discover, ingest and archive customer source files.",
    start_date=datetime(2026, 12, 2, tzinfo=timezone.utc),
    schedule="30 20 * * *",  # 02:00 AM IST (20:30 UTC)
    catchup=False,
    max_active_runs=1,
    max_active_tasks=4,
    default_args={
        "owner": "data-platform",
        "retries": 0,
    },
    tags=["customer-revenue", "ingestion", "phase-6"],
) as dag:

    discover_files = PythonOperator(
        task_id="discover_incoming_files",
        python_callable=discover_incoming_files,
    )

    process_files = PythonOperator.partial(
        task_id="process_and_archive_file",
        python_callable=process_and_archive_file,
        retries=0,
    ).expand(
        op_kwargs=discover_files.output,
    )

    discover_files >> process_files