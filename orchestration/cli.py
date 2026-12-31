import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from uuid import uuid4

from orchestration.services import (
    dispatch_retries,
    discover_source_files,
    ingest_file,
    recover_snapshots,
)

from observability.logging_config import configure_logging


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Customer Revenue Data Platform orchestration CLI."
    )

    subparsers = parser.add_subparsers(
        dest="command",
        required=True,
    )

    ingest_parser = subparsers.add_parser(
        "ingest-file",
        help="Register and process a source file.",
    )

    discover_parser = subparsers.add_parser(
        "discover-files",
        help="Discover eligible incoming source files.",
    )

    discover_parser.add_argument(
        "--file-name",
        help="Manually select a specific incoming filename.",
    )

    ingest_parser.add_argument(
        "--source-path",
        type=Path,
        required=True,
    )
    ingest_parser.add_argument("--worker-id")

    retry_parser = subparsers.add_parser(
        "dispatch-retries",
        help="Dispatch and execute due ingestion retries.",
    )
    retry_parser.add_argument("--worker-id")
    retry_parser.add_argument("--batch-size", type=int, default=10)

    recovery_parser = subparsers.add_parser(
        "recover",
        help="Recover pending snapshot registrations.",
    )
    recovery_parser.add_argument("--worker-id")

    return parser


def resolve_worker_id(worker_id: str | None) -> str:
    resolved = worker_id or f"orchestration:{uuid4().hex}"

    if not resolved.strip():
        raise ValueError("Worker ID cannot be empty.")

    if len(resolved) > 100:
        raise ValueError("Worker ID cannot exceed 100 characters.")

    return resolved



def execute(args: argparse.Namespace) -> dict:
    if args.command == "discover-files":
        result = discover_source_files(
            manual_file_name=args.file_name,
        )

        return {
            "operation": args.command,
            "result": result,
        }

    worker_id = resolve_worker_id(args.worker_id)

    if args.command == "ingest-file":
        result = ingest_file(
            source_path=args.source_path,
            worker_id=worker_id,
        )

    elif args.command == "dispatch-retries":
        if args.batch_size <= 0:
            raise ValueError("Batch size must be positive.")

        result = dispatch_retries(
            worker_id=worker_id,
            batch_size=args.batch_size,
        )

    elif args.command == "recover":
        recovery_result = recover_snapshots(worker_id=worker_id)
        result = asdict(recovery_result)

    else:
        raise ValueError(f"Unsupported command: {args.command}")

    return {
        "operation": args.command,
        "worker_id": worker_id,
        "result": result,
    }



def main(argv: list[str] | None = None) -> int:
    configure_logging()

    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        output = execute(args)

        print(
            json.dumps(
                output,
                default=str,
                separators=(",", ":"),
            )
        )

        return 0

    except Exception as exc:
        print(
            json.dumps(
                {
                    "operation": args.command,
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                },
                separators=(",", ":"),
            ),
            file=sys.stderr,
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
