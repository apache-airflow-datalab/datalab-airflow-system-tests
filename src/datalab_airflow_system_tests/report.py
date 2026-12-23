"""Build public history and reconcile the two operational GitHub issues."""

import json
import re
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from .smoke import TASKS

DIAGNOSTICS = {
    "airflow-startup",
    "airflow-runtime",
    "configuration",
    "credit-check",
    "credit-thresholds",
    "dag-failed",
    "dag-timeout",
    "deferral-or-task-check",
    "insufficient-credit",
    "workflow-failure",
}
HISTORY_WINDOW = timedelta(days=7)
PACKAGES = ("apache-airflow", "apache-airflow-providers-datalab", "datalab-python-sdk")


def duration(value: object) -> float | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value < 86400:
        return round(value, 1)
    return None


def fields(value: object) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def safe_run(result: dict[str, Any], run_id: str, url: str, now: datetime) -> dict[str, Any]:
    if not re.fullmatch(r"\d+-\d+", run_id) or not re.fullmatch(
        r"https://github\.com/[\w.-]+/[\w.-]+/actions/runs/\d+/attempts/\d+", url
    ):
        raise ValueError("Invalid GitHub run reference")
    if now.utcoffset() is None:
        raise ValueError("GitHub run timestamp must include a timezone")
    return {
        "id": run_id,
        "url": url,
        "timestamp": now.astimezone(UTC).isoformat(timespec="seconds"),
        **safe_result(result),
    }


def safe_result(result: dict[str, Any]) -> dict[str, Any]:
    checks = {}
    for name in (*TASKS, "defer_resume"):
        check = fields(fields(result.get("checks")).get(name))
        state = check.get("status")
        if state in ("pass", "fail", "skipped", "incomplete"):
            checks[name] = {"status": state, "seconds": duration(check.get("seconds"))}
    versions = {}
    for name in PACKAGES:
        version = fields(result.get("versions")).get(name)
        if isinstance(version, str) and re.fullmatch(r"[0-9][a-zA-Z0-9.+!-]{0,49}", version):
            versions[name] = version
    status = result.get("status")
    diagnostic = result.get("diagnostic")
    return {
        "status": status if status in ("pass", "fail", "blocked") else "fail",
        "diagnostic": diagnostic if isinstance(diagnostic, str) and diagnostic in DIAGNOSTICS else None,
        "seconds": duration(result.get("seconds")),
        "versions": versions,
        "checks": checks,
    }


def run_order(run: dict[str, Any]) -> tuple[str, int, int]:
    run_id, attempt = run["id"].split("-")
    return run["timestamp"], int(run_id), int(attempt)


def read_history(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    history = fields(json.loads(path.read_text()))
    recent = history.get("recent")
    candidates = recent if isinstance(recent, list) else []
    runs = {}
    for record in [history.get("last_pass"), *candidates]:
        data = fields(record)
        if data.get("status") not in ("pass", "fail", "blocked"):
            continue
        try:
            run = safe_run(data, data["id"], data["url"], datetime.fromisoformat(data["timestamp"]))
        except (KeyError, TypeError, ValueError):
            continue
        runs[run["id"]] = run
    return sorted(runs.values(), key=run_order, reverse=True)


def update_history(
    path: Path,
    result: dict[str, Any],
    run_id: str,
    url: str,
    attempted_at: datetime,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    run = safe_run(result, run_id, url, attempted_at)
    previous = [item for item in read_history(path) if item["id"] != run_id]
    runs = sorted([run, *previous], key=run_order, reverse=True)
    cutoff = (now or datetime.now(UTC)) - HISTORY_WINDOW
    recent = [item for item in runs if datetime.fromisoformat(item["timestamp"]) > cutoff]
    last_pass = next((item for item in runs if item["status"] == "pass"), None)
    history = {"recent": recent, "last_pass": last_pass}
    path.write_text(json.dumps(history, indent=2, allow_nan=False) + "\n")
    return run


def should_reconcile(path: Path, run: dict[str, Any]) -> bool:
    history = read_history(path)
    return not history or run_order(run) >= run_order(history[0])


def gh(*args: str, payload: dict[str, Any] | None = None) -> str:
    command = ["gh", *args]
    if payload is not None:
        command.extend(["--input", "-"])
    response = subprocess.run(
        command,
        input=json.dumps(payload) if payload is not None else None,
        text=True,
        stdout=subprocess.PIPE,
        check=True,
        timeout=30,
    )
    return response.stdout


def issue_attempt(body: str) -> tuple[str, int, int] | None:
    match = re.search(r"<!-- smoke-attempt: (\S+) (\d+-\d+) -->", body)
    if not match:
        return None
    stamp, run_id = match.groups()
    try:
        timestamp = datetime.fromisoformat(stamp)
    except ValueError:
        return None
    if timestamp.utcoffset() is None:
        return None
    return run_order(
        {"id": run_id, "timestamp": timestamp.astimezone(UTC).isoformat(timespec="seconds")}
    )


def reconcile_issue(
    repo: str, label: str, title: str, active: bool, owner: str, run: dict[str, Any], detail: str
) -> None:
    # Closed alerts also carry a watermark so an older rerun cannot re-open a resolved condition.
    pages = json.loads(
        gh(
            "api",
            "--paginate",
            "--slurp",
            f"repos/{repo}/issues?state=all&labels={label}&per_page=100",
        )
    )
    issues = [issue for page in pages for issue in page if "pull_request" not in issue]
    for issue in issues:
        if (previous := issue_attempt(issue["body"] or "")) and previous > run_order(run):
            return
    issues = [issue for issue in issues if issue["state"] == "open"]
    url = run["url"]
    marker = f"<!-- smoke-attempt: {run['timestamp']} {run['id']} -->"
    if not active:
        for issue in issues:
            gh(
                "api",
                "--method",
                "PATCH",
                f"repos/{repo}/issues/{issue['number']}",
                payload={
                    "state": "closed",
                    "state_reason": "completed",
                    "body": f"Recovered on [this workflow run]({url}).\n\n{marker}",
                },
            )
        return
    body = f"{detail}\n\n[Latest workflow run]({url})\n\n{marker}"
    if not issues:
        number = json.loads(
            gh(
                "api",
                "--method",
                "POST",
                f"repos/{repo}/issues",
                payload={
                    "title": title,
                    "body": body,
                    "labels": [label],
                    "assignees": [owner],
                },
            )
        )["number"]
    else:
        number = issues[0]["number"]
        gh(
            "api",
            "--method",
            "PATCH",
            f"repos/{repo}/issues/{number}",
            payload={
                "body": body,
                "assignees": [owner],
            },
        )
    assignees = json.loads(gh("api", f"repos/{repo}/issues/{number}", "--jq", "[.assignees[].login]"))
    if owner.casefold() not in {name.casefold() for name in assignees}:
        raise RuntimeError(f"GitHub didn't assign alert #{number} to {owner}")


def sync_alerts(
    repo: str,
    run: dict[str, Any],
    credit: str,
    report_failed: bool,
    *,
    assignee: str,
    history_available: bool = True,
) -> None:
    if len(assignee) > 39 or not re.fullmatch(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*", assignee):
        raise ValueError("Set ALERT_ASSIGNEE to a GitHub username without the @ prefix")
    status = run["status"]
    failure = True if report_failed or status == "fail" else (False if status == "pass" else None)
    detail = []
    if status == "fail":
        diagnostic = run["diagnostic"] or "workflow-failure"
        detail.append(f"The system-test workflow failed at `{diagnostic}`.")
    if report_failed:
        detail.append("The reporting workflow failed to publish the dashboard.")
    if not history_available:
        failure = True
        detail.append("The alert workflow could not read dashboard history.")
    errors = []
    for label, color, description, title, active, message in (
        (
            "system-test-failure",
            "b60205",
            "Provider or workflow failure",
            "Datalab Airflow system-test failure",
            failure,
            "\n\n".join(detail),
        ),
        (
            "system-test-low-credit",
            "fbca04",
            "Datalab smoke-test credits need replenishment",
            "Datalab system-test credits are low",
            {"low": True, "healthy": False}.get(credit),
            "Check the Team balance and API key spending limit privately, then rerun the production workflow.",
        ),
    ):
        if active is None or (not active and not history_available):
            continue
        try:
            gh(
                "label",
                "create",
                label,
                "--repo",
                repo,
                "--color",
                color,
                "--description",
                description,
                "--force",
            )
            reconcile_issue(repo, label, title, active, assignee, run, message)
        except Exception as error:
            error.add_note(f"While reconciling {label}")
            errors.append(error)
    if errors:
        raise ExceptionGroup("Could not reconcile system-test alerts", errors)
