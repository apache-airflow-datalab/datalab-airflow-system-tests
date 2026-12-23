"""Workflow and local command-line entry points."""

import argparse
import json
import os
import re
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .report import (
    HISTORY_WINDOW,
    PACKAGES,
    safe_result,
    safe_run,
    should_reconcile,
    sync_alerts,
    update_history,
)
from .smoke import api_credentials, check_credits, smoke


def installed_versions(airflow: Path) -> dict[str, str]:
    code = (
        "import json, sys; from importlib.metadata import version; "
        "print(json.dumps({name: version(name) for name in sys.argv[1:]}))"
    )
    output = subprocess.check_output(
        [str(airflow.with_name("python")), "-c", code, *PACKAGES],
        text=True,
        stderr=subprocess.DEVNULL,
        timeout=15,
    )
    versions: dict[str, str] = json.loads(output)
    return versions


def emit(name: str, value: str) -> None:
    if output := os.environ.get("GITHUB_OUTPUT"):
        with Path(output).open("a") as target:
            target.write(f"{name}={value}\n")


def compatibility_source(target: str) -> str:
    if re.fullmatch(r"[0-9a-f]{40}", target):
        return f"Airflow and provider from [apache/airflow@{target}](https://github.com/apache/airflow/commit/{target})"
    elif re.fullmatch(r"3\.[0-9]+\.[0-9]+rc[0-9]+", target):
        return f"Airflow {target} with the released provider"
    raise argparse.ArgumentTypeError("expected an Airflow 3 RC version or a full lowercase commit SHA")


def summarize_compatibility(source: str, result: dict[str, Any]) -> None:
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        print(f"## Compatibility · {result['status']}\n\n{source}\n", file=summary)
        if result["diagnostic"]:
            print(f"Diagnostic: {result['diagnostic']}\n", file=summary)
        for package, version in result["versions"].items():
            print(f"- {package} {version}", file=summary)
        if result["checks"]:
            print("\n| Check | Result | Seconds |\n| --- | --- | --- |", file=summary)
            for name, check in result["checks"].items():
                seconds = check["seconds"] if check["seconds"] is not None else "—"
                print(f"| {name} | {check['status']} | {seconds} |", file=summary)


def run_smoke(args: argparse.Namespace) -> int:
    start = time.monotonic()
    airflow = args.airflow.resolve()
    try:
        versions = installed_versions(airflow)
    except (OSError, ValueError, subprocess.SubprocessError):
        result: dict[str, Any] = {"status": "fail", "diagnostic": "workflow-failure"}
    else:
        result = {**smoke(airflow, args.logs), "versions": versions}
    credit = result.pop("credit", "unknown")
    result["seconds"] = round(time.monotonic() - start, 1)
    if args.source is not None:
        result = safe_result(result)
        summarize_compatibility(args.source, result)
        return int(result["status"] != "pass")
    emit("credit", credit)
    report = json.dumps(result, separators=(",", ":"))
    print(report)
    emit("timestamp", datetime.now(UTC).isoformat(timespec="seconds"))
    emit("result", report)
    return int(result["status"] == "fail")


def main() -> int:
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--airflow", type=Path, default=Path(".local/airflow/bin/airflow"))
    run.add_argument("--compatibility", type=compatibility_source, dest="source", metavar="TARGET")
    run.add_argument("--logs", type=Path)
    commands.add_parser("credits")
    publish = commands.add_parser("history")
    publish.add_argument("path", type=Path)
    alerts = commands.add_parser("alerts")
    alerts.add_argument("path", type=Path)
    args = parser.parse_args()
    if args.command == "run":
        if args.source is not None and not os.environ.get("GITHUB_STEP_SUMMARY"):
            parser.error("--compatibility requires GITHUB_STEP_SUMMARY")
        return run_smoke(args)

    if args.command == "credits":
        if os.environ.get("GITHUB_ACTIONS"):
            parser.error("Check individual limits locally")
        limits = check_credits(*api_credentials(), private=True)
        print(json.dumps(limits))
        return int(limits.get("status") == "fail")

    result = json.loads(
        os.environ.get("SMOKE_RESULT") or '{"status":"fail","diagnostic":"workflow-failure"}'
    )
    run_id, url = os.environ["RUN_ID"], os.environ["RUN_URL"]
    now = datetime.now(UTC)
    timestamp = os.environ.get("RUN_TIMESTAMP")
    attempted_at = datetime.fromisoformat(timestamp) if timestamp else now
    if args.command == "history":
        update_history(args.path, result, run_id, url, attempted_at, now=now)
    else:
        run_data = safe_run(result, run_id, url, attempted_at)
        if attempted_at <= now - HISTORY_WINDOW:
            print("Skipping alerts for a smoke attempt outside the retention window.")
            return 0
        history_available = os.environ.get("HISTORY_UNAVAILABLE") != "true"
        if history_available:
            try:
                if not should_reconcile(args.path, run_data):
                    print("Skipping alerts for an older smoke attempt.")
                    return 0
            except (OSError, ValueError):
                history_available = False
        sync_alerts(
            os.environ["GITHUB_REPOSITORY"],
            run_data,
            os.environ.get("CREDIT", "unknown"),
            os.environ.get("REPORT_FAILED") == "true",
            assignee=os.environ.get("ALERT_ASSIGNEE", "").strip(),
            history_available=history_available,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
