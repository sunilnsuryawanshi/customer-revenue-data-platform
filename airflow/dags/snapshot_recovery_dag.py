
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.providers.standard.operators.python import PythonOperator


PROJECT_ROOT = Path("/opt/airflow/project")
APP_PYTHON = Path("/opt/airflow/app-venv/bin/python")


def recover_pending_snapshots(**context) -> dict:
    """Recover pending snapshots through the existing application CLI."""

    worker_id = f"airflow:snapshot-recovery:{uuid4().hex}"

    command = [
        str(APP_PYTHON),
        "-m",
        "orchestration.cli",
        "recover",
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
            "Snapshot recovery CLI failed. "
            f"Exit code: {completed.returncode}. "
            f"Error: {completed.stderr[-4000:]}"
        )

    try:
        output = json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        raise AirflowException(
            "Snapshot recovery CLI did not return valid JSON. "
            f"Output: {completed.stdout[-2000:]}"
        ) from exc

    if output.get("operation") != "recover":
        raise AirflowException(
            "Unexpected operation returned by snapshot recovery CLI."
        )

    result = output.get("result")

    if not isinstance(result, dict):
        raise AirflowException(
            "Snapshot recovery result is not a valid object."
        )

    required_fields = {
        "claimed",
        "succeeded",
        "failed",
        "skipped",
        "manual_intervention_required",
    }

    if not required_fields.issubset(result):
        raise AirflowException(
            "Snapshot recovery result is missing required summary fields."
        )

    summary = {
        field: result[field]
        for field in required_fields
    }

    if any(
        not isinstance(value, int) or isinstance(value, bool) or value < 0
        for value in summary.values()
    ):
        raise AirflowException(
            "Snapshot recovery result contains invalid summary values."
        )

    print(
        "Snapshot recovery summary: "
        + json.dumps(summary, sort_keys=True)
    )

    if summary["failed"] > 0:
        raise AirflowException(
            f"{summary['failed']} snapshot recovery attempt(s) failed. "
            "Check the application recovery logs."
        )

    if summary["manual_intervention_required"] > 0:
        raise AirflowException(
            f"{summary['manual_intervention_required']} snapshot(s) "
            "require manual intervention."
        )

    return {
        "worker_id": worker_id,
        "summary": summary,
    }


with DAG(
    dag_id="snapshot_recovery",
    description="Recover pending and interrupted snapshot registrations.",
    start_date=datetime(2026, 12, 2, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 0,
    },
    tags=["customer-revenue", "snapshot", "recovery", "phase-6"],
) as dag:

    recover_snapshots = PythonOperator(
        task_id="recover_pending_snapshots",
        python_callable=recover_pending_snapshots,
        retries=0,
    )