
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

DEFAULT_BATCH_SIZE = 10


def dispatch_due_retries(**context) -> dict:
    """Execute due retries through the existing application CLI."""

    worker_id = f"airflow:retry-dispatcher:{uuid4().hex}"

    command = [
        str(APP_PYTHON),
        "-m",
        "orchestration.cli",
        "dispatch-retries",
        "--worker-id",
        worker_id,
        "--batch-size",
        str(DEFAULT_BATCH_SIZE),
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
            "Retry dispatcher CLI failed. "
            f"Exit code: {completed.returncode}. "
            f"Error: {completed.stderr[-4000:]}"
        )

    try:
        output = json.loads(completed.stdout.strip())
    except json.JSONDecodeError as exc:
        raise AirflowException(
            "Retry dispatcher CLI did not return valid JSON. "
            f"Output: {completed.stdout[-2000:]}"
        ) from exc

    result = output.get("result", output)
    summary = result.get("summary")

    if not isinstance(summary, dict):
        raise AirflowException(
            "Retry dispatcher result does not contain a valid summary."
        )

    print(
        "Retry dispatch summary: "
        + json.dumps(summary, sort_keys=True)
    )

    if summary.get("failed", 0) > 0:
        raise AirflowException(
            f"{summary['failed']} retry attempt(s) failed. "
            "See the dispatch summary and application logs."
        )

    return {
        "worker_id": worker_id,
        "summary": summary,
        "dispatches": result.get("dispatches", []),
    }


with DAG(
    dag_id="retry_dispatcher",
    description="Dispatch and execute due customer ingestion retries.",
    start_date=datetime(2026, 12, 2, tzinfo=timezone.utc),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 0,
    },
    tags=["customer-revenue", "retry", "phase-6"],
) as dag:

    dispatch_retries = PythonOperator(
        task_id="dispatch_due_retries",
        python_callable=dispatch_due_retries,
        retries=0,
    )