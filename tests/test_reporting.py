import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta

import pytest

from datalab_airflow_system_tests import __main__, report

NOW = datetime(2026, 12, 22, tzinfo=UTC)
URL = "https://github.com/example/airflow-system-tests/actions/runs/1/attempts/1"


def test_history_retains_last_pass_and_only_publishes_approved_fields(tmp_path):
    path = tmp_path / "history.json"
    report.update_history(path, {"status": "pass"}, "1-1", URL, NOW - timedelta(days=8), now=NOW)
    data = {
        "status": "blocked",
        "diagnostic": "insufficient-credit",
        "credit": "low",
        "credits_remaining_cents": 2,
        "document": "PRIVATE",
        "versions": {"apache-airflow": "3.4.1", "datalab-python-sdk": "PRIVATE", "other": "5.1"},
        "checks": {"convert": {"status": "fail", "seconds": 1.12, "error": "PRIVATE"}},
        "seconds": 12.2,
    }
    report.update_history(path, data, "2-1", URL, NOW, now=NOW)
    report.update_history(path, data, "2-1", URL, NOW, now=NOW)
    history = json.loads(path.read_text())
    assert history["last_pass"]["id"] == "1-1"
    [latest] = history["recent"]
    assert latest["status"] == "blocked"
    assert latest["seconds"] == 12.2
    assert latest["checks"] == {"convert": {"status": "fail", "seconds": 1.1}}
    assert latest["versions"] == {"apache-airflow": "3.4.1"}
    assert "PRIVATE" not in path.read_text()
    assert "credits_remaining_cents" not in path.read_text()
    assert "credit" not in latest


@pytest.fixture
def github_issues(monkeypatch):
    issues = {}

    def github(*args, payload=None):
        if args[:2] == ("label", "create"):
            return ""
        if args[:3] == ("api", "--paginate", "--slurp"):
            label = args[3].split("labels=")[1].split("&")[0]
            return json.dumps([[issue for issue in issues.values() if label in issue["labels"]]])
        if args[:3] == ("api", "--method", "POST"):
            number = len(issues) + 1
            issues[number] = {**payload, "number": number, "state": "open"}
            return json.dumps(issues[number])
        if args[:3] == ("api", "--method", "PATCH"):
            issues[int(args[3].split("/")[-1])].update(payload)
            return ""
        if args[0] == "api" and args[-2] == "--jq":
            return json.dumps(issues[int(args[1].split("/")[-1])]["assignees"])
        raise AssertionError(args)

    monkeypatch.setattr(report, "gh", github)
    return issues


def attempt(status, number, diagnostic=None):
    return report.safe_run(
        {"status": status, "diagnostic": diagnostic},
        f"{number}-1",
        URL.replace("/runs/1/", f"/runs/{number}/"),
        NOW + timedelta(hours=number),
    )


def test_failure_low_credit_and_recovery_reconcile_independent_issues(github_issues):
    report.sync_alerts(
        "example/repo",
        attempt("fail", 1, "dag-failed"),
        "low",
        report_failed=False,
        assignee="test-maintainer",
    )
    report.sync_alerts(
        "example/repo",
        attempt("fail", 2, "dag-failed"),
        "low",
        report_failed=False,
        assignee="test-maintainer",
    )
    assert list(github_issues) == [1, 2]
    assert all("/2/attempts" in issue["body"] for issue in github_issues.values())
    assert all(issue["assignees"] == ["test-maintainer"] for issue in github_issues.values())
    report.sync_alerts(
        "example/repo", attempt("blocked", 3), "low", report_failed=False, assignee="test-maintainer"
    )
    assert all(issue["state"] == "open" for issue in github_issues.values())
    report.sync_alerts(
        "example/repo", attempt("pass", 4), "healthy", report_failed=False, assignee="test-maintainer"
    )
    assert all(issue["state"] == "closed" for issue in github_issues.values())
    report.sync_alerts(
        "example/repo", attempt("pass", 5), "healthy", report_failed=True, assignee="test-maintainer"
    )
    assert list(github_issues) == [1, 2, 3]
    assert "failed to publish the dashboard" in github_issues[3]["body"]


def test_alert_watermark_survives_missing_publication(github_issues):
    report.sync_alerts(
        "example/repo",
        attempt("fail", 2, "dag-failed"),
        "low",
        report_failed=True,
        assignee="test-maintainer",
    )
    report.sync_alerts(
        "example/repo", attempt("pass", 1), "healthy", report_failed=False, assignee="test-maintainer"
    )
    assert all(issue["state"] == "open" for issue in github_issues.values())
    assert all("/2/attempts" in issue["body"] for issue in github_issues.values())

    report.sync_alerts(
        "example/repo", attempt("pass", 3), "healthy", report_failed=False, assignee="test-maintainer"
    )
    report.sync_alerts(
        "example/repo",
        attempt("fail", 2, "dag-failed"),
        "low",
        report_failed=True,
        assignee="test-maintainer",
    )
    assert list(github_issues) == [1, 2]
    assert all(issue["state"] == "closed" for issue in github_issues.values())


def test_history_read_failure_can_alert_and_cannot_close_issues(github_issues):
    report.sync_alerts(
        "example/repo", attempt("blocked", 1), "low", report_failed=False, assignee="test-maintainer"
    )
    report.sync_alerts(
        "example/repo",
        attempt("fail", 2, "dag-failed"),
        "healthy",
        report_failed=True,
        assignee="test-maintainer",
        history_available=False,
    )
    assert all(issue["state"] == "open" for issue in github_issues.values())
    assert "could not read dashboard history" in github_issues[2]["body"]
    assert "`dag-failed`" in github_issues[2]["body"]


def test_publishing_resanitizes_retained_entries_and_last_pass(tmp_path):
    path = tmp_path / "history.json"
    last_pass = report.safe_run({"status": "pass"}, "1-1", URL, NOW - timedelta(days=8))
    recent = report.safe_run({"status": "fail"}, "2-1", URL, NOW - timedelta(days=1))
    path.write_text(
        json.dumps(
            {
                "last_pass": {**last_pass, "credit_balance": "PRIVATE"},
                "recent": [
                    {**recent, "checks": {"verify": {"status": "fail", "document": "PRIVATE"}}},
                    {**recent, "id": "bad-id", "timestamp": "malformed"},
                ],
            }
        )
    )
    report.update_history(path, {"status": "fail"}, "3-1", URL, NOW, now=NOW)
    history = json.loads(path.read_text())
    assert history["last_pass"] == last_pass
    assert [item["id"] for item in history["recent"]] == ["3-1", "2-1"]
    assert history["recent"][1]["checks"]["verify"] == {"status": "fail", "seconds": None}
    assert "PRIVATE" not in path.read_text()


def test_reporting_retry_preserves_attempt_and_does_not_reconcile_older_alerts(tmp_path):
    path = tmp_path / "history.json"
    old = NOW - timedelta(days=2)
    new_url = URL.replace("/runs/1/", "/runs/2/")
    report.update_history(path, {"status": "pass"}, "1-1", URL, old, now=old)
    report.update_history(path, {"status": "fail"}, "2-1", new_url, NOW, now=NOW)
    retry = report.update_history(path, {"status": "pass"}, "1-1", URL, old, now=NOW)
    history = json.loads(path.read_text())
    assert history["recent"][0]["status"] == "fail"
    assert history["recent"][1] == retry == history["last_pass"]
    assert retry["timestamp"] == old.isoformat(timespec="seconds")
    assert not report.should_reconcile(path, retry)
    assert report.should_reconcile(path, history["recent"][0])


@pytest.mark.parametrize("fail_on", ["label", "issue"])
def test_github_failure_leaves_other_alert_independent(monkeypatch, fail_on):
    updated = []

    def github(command, *args, **kwargs):
        if command == fail_on and "system-test-failure" in args:
            raise subprocess.TimeoutExpired(command, 30)
        return "[]"

    def reconcile(repo, label, title, active, owner, run, detail):
        updated.append((label, detail))
        github("issue", label)

    monkeypatch.setattr(report, "gh", github)
    monkeypatch.setattr(report, "reconcile_issue", reconcile)
    failed = {"status": "fail", "diagnostic": "dag-failed", "url": URL}
    with pytest.raises(ExceptionGroup) as errors:
        report.sync_alerts("example/repo", failed, "low", report_failed=True, assignee="test-maintainer")
    assert len(errors.value.exceptions) == 1
    assert updated[-1][0] == "system-test-low-credit"
    if fail_on == "issue":
        assert "`dag-failed`" in updated[0][1]
        assert "failed to publish the dashboard" in updated[0][1]


def test_corrupt_history_does_not_stop_alert_cli(tmp_path, monkeypatch):
    path = tmp_path / "history.json"
    path.write_text("incomplete")
    monkeypatch.setattr(sys, "argv", ["runner", "alerts", str(path)])
    monkeypatch.setenv("RUN_ID", "1-1")
    monkeypatch.setenv("RUN_URL", URL)
    monkeypatch.delenv("RUN_TIMESTAMP", raising=False)
    monkeypatch.delenv("HISTORY_UNAVAILABLE", raising=False)
    monkeypatch.setenv("GITHUB_REPOSITORY", "example/repo")
    monkeypatch.setenv("ALERT_ASSIGNEE", "test-maintainer")
    seen = []
    monkeypatch.setattr(__main__, "sync_alerts", lambda *args, **kwargs: seen.append(kwargs))
    assert __main__.main() == 0
    assert seen == [{"assignee": "test-maintainer", "history_available": False}]


def test_expired_run_does_not_alert_when_history_is_unavailable(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["runner", "alerts", str(tmp_path / "unavailable.json")])
    monkeypatch.setenv("RUN_ID", "1-1")
    monkeypatch.setenv("RUN_URL", URL)
    monkeypatch.setenv("RUN_TIMESTAMP", (datetime.now(UTC) - timedelta(days=9)).isoformat())
    monkeypatch.setenv("HISTORY_UNAVAILABLE", "true")
    monkeypatch.setenv("CREDIT", "low")
    monkeypatch.setenv("REPORT_FAILED", "true")
    monkeypatch.setenv("GITHUB_REPOSITORY", "example/repo")
    monkeypatch.setenv("ALERT_ASSIGNEE", "test-maintainer")
    seen = []
    monkeypatch.setattr(__main__, "sync_alerts", lambda *args, **kwargs: seen.append(kwargs))
    assert __main__.main() == 0
    assert not seen


@pytest.mark.parametrize("assignee", ["", "@maintainer", "a--b", "a/b"])
def test_invalid_assignee_fails_before_contacting_github(monkeypatch, assignee):
    def fail_if_called(*args, **kwargs):
        pytest.fail("unexpected GitHub call")

    monkeypatch.setattr(report, "gh", fail_if_called)
    with pytest.raises(ValueError, match="Set ALERT_ASSIGNEE"):
        report.sync_alerts(
            "example/repo", attempt("fail", 1), "low", report_failed=False, assignee=assignee
        )
