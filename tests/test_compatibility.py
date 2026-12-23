import subprocess
import sys
from pathlib import Path

import pytest

from datalab_airflow_system_tests import __main__ as cli

INSTALL = Path("scripts/install-compatibility.sh").resolve()


@pytest.mark.parametrize("target", ["main", "refs/pull/1/head", "abcdef", "3.4.1", "3.4.1rc2\nfoo"])
def test_reject_unpinned_targets(tmp_path, target):
    result = subprocess.run(["bash", INSTALL, target], cwd=tmp_path, capture_output=True)
    assert result.returncode and b"Expected an exact" in result.stdout


def test_source_requires_upstream_main(tmp_path, monkeypatch):
    upstream = tmp_path / "upstream"
    upstream.mkdir()

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=upstream, text=True).strip()

    git("init", "-b", "main")
    git("config", "user.name", "Fixture")
    git("config", "user.email", "test@example.org")
    git("config", "commit.gpgsign", "false")
    git("commit", "--allow-empty", "-m", "initial")
    git("switch", "-c", "other")
    git("commit", "--allow-empty", "-m", "other")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.{upstream}.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", "https://github.com/apache/airflow.git")
    result = subprocess.run(
        ["bash", INSTALL, git("rev-parse", "HEAD")], cwd=tmp_path, capture_output=True
    )
    assert result.returncode and b"first-parent" in result.stdout


@pytest.mark.parametrize("target", ["a" * 40, "3.4.1rc2"])
@pytest.mark.parametrize("status", ["pass", "blocked", "fail"])
def test_compatibility_summary_only(tmp_path, monkeypatch, capsys, target, status):
    summary = tmp_path / "summary"
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(sys, "argv", ["runner", "run", "--compatibility", target])
    versions = dict(zip(cli.PACKAGES, ["3.5.0", "0.1.0", "0.17.1"], strict=True))
    monkeypatch.setattr(cli, "installed_versions", lambda path: versions)
    monkeypatch.setattr(
        cli,
        "smoke",
        lambda *args: {
            "status": status,
            "credit": "low",
            "diagnostic": "insufficient-credit" if status == "blocked" else "PRIVATE",
            "checks": {"defer_resume": {"status": "pass", "seconds": None}, "PRIVATE": {}},
            "credits_remaining_cents": 98765,
        },
    )
    assert cli.main() == int(status != "pass")
    assert not output.exists()
    assert not capsys.readouterr().out
    report = summary.read_text()
    assert target in report and f"Compatibility · {status}" in report
    assert all(f"{name} {version}" in report for name, version in versions.items())
    assert "defer_resume | pass" in report
    assert ("insufficient-credit" in report) == (status == "blocked")
    assert "PRIVATE" not in report and "98765" not in report


@pytest.mark.parametrize("target", ["main", "3.4.1", "3.4.1rc2\nfoo", "a" * 39, "3.4.١rc2", "3.4.1rc2"])
def test_cli_rejects_invalid_setup_before_running(tmp_path, monkeypatch, target):
    if target == "3.4.1rc2":
        monkeypatch.delenv("GITHUB_STEP_SUMMARY", raising=False)
    else:
        monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary"))
    monkeypatch.setattr(sys, "argv", ["runner", "run", "--compatibility", target])
    monkeypatch.setattr(cli, "installed_versions", lambda path: pytest.fail("unexpected Airflow call"))
    monkeypatch.setattr(cli, "smoke", lambda *args: pytest.fail("unexpected billable run"))
    with pytest.raises(SystemExit) as error:
        cli.main()
    assert error.value.code == 2
