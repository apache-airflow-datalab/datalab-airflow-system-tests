import json
import os
import subprocess
import sys
from pathlib import Path
from threading import Thread

import pytest

from datalab_airflow_system_tests.smoke import smoke, valid_host

from .fake_datalab import DatalabServer


@pytest.fixture
def datalab(monkeypatch):
    with DatalabServer() as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        for name, value in {
            "DATALAB_HOST": server.url,
            "DATALAB_API_KEY": "local-test-key",
            "DATALAB_PIPELINE_ID": "pl_smoke",
            "CREDIT_THRESHOLDS": '{"minimum": 5, "low": 10}',
        }.items():
            monkeypatch.setenv(name, value)
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize(
    ("balance", "expected"),
    [
        (0, {"status": "blocked", "diagnostic": "insufficient-credit", "credit": "low"}),
        ("100", {"status": "fail", "diagnostic": "credit-check", "credit": "unknown"}),
        (True, {"status": "fail", "diagnostic": "credit-check", "credit": "unknown"}),
    ],
)
def test_credit_preflight(datalab, balance, expected):
    datalab.balance = balance
    assert smoke(Path("/missing-airflow"), None) == expected
    assert not datalab.submissions


@pytest.mark.parametrize("failed", [None, "segment"])
def test_airflow_runtime(datalab, tmp_path, monkeypatch, failed):
    if not (airflow := os.environ.get("SMOKE_AIRFLOW")):
        pytest.skip("set SMOKE_AIRFLOW to the installed Airflow executable")
    datalab.failed = failed
    home = tmp_path / "airflow"
    actions_output = tmp_path / "github_output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(actions_output))
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "datalab_airflow_system_tests",
            "run",
            "--airflow",
            airflow,
            *([] if failed is None else ["--logs", str(home)]),
        ],
        capture_output=True,
        text=True,
        timeout=1000,
    )
    result = json.loads(completed.stdout)
    outputs = dict(line.split("=", 1) for line in actions_output.read_text().splitlines())
    assert json.loads(outputs["result"]) == result
    assert outputs["credit"] == "healthy"
    assert set(result["versions"]) == {
        "apache-airflow",
        "apache-airflow-providers-datalab",
        "datalab-python-sdk",
    }
    assert completed.returncode == int(failed is not None)
    assert set(datalab.submissions) == {"convert", "extract", "segment", "pipelines/pl_smoke/run"}, (
        result,
        home,
    )
    assert len(datalab.submissions) == 4
    if failed:
        assert result["status"] == "fail", (result, home)
        assert result["checks"]["segment"]["status"] == "fail"
    else:
        assert result["status"] == "pass", (result, home)
        assert result["checks"]["defer_resume"]["status"] == "pass"
        assert result["checks"]["verify"]["status"] == "pass"
        assert not list(tmp_path.glob("datalab-smoke-*"))


@pytest.mark.parametrize(
    "thresholds", ["5", '{"minimum": true, "low": 10}', '{"minimum": 10, "low": 5}']
)
def test_invalid_thresholds_block_all_submissions(datalab, monkeypatch, thresholds):
    monkeypatch.setenv("CREDIT_THRESHOLDS", thresholds)
    assert smoke(Path("/missing-airflow"), None)["diagnostic"] == "credit-thresholds"
    assert not datalab.submissions


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        ("https://www.datalab.to", True),
        ("https://api.example.com", True),
        ("http://127.0.0.1:8000", True),
        ("http://api.example.com", False),
        ("https://api.example.com/api/v1", False),
        ("https://name@api.example.com", False),
    ],
)
def test_host_overrides_require_an_https_origin_or_loopback(host, expected):
    assert valid_host(host) is expected


def test_defaults_to_hosted_api(monkeypatch):
    from datalab_airflow_system_tests import smoke as runner

    monkeypatch.delenv("DATALAB_HOST", raising=False)
    monkeypatch.setenv("DATALAB_API_KEY", "test-key")
    monkeypatch.setenv("DATALAB_PIPELINE_ID", "pl_smoke")
    monkeypatch.setenv("CREDIT_THRESHOLDS", '{"minimum": 5, "low": 10}')
    seen = []
    monkeypatch.setattr(runner, "get_credits", lambda host, key: seen.append(host) or 0)
    assert smoke(Path("/missing-airflow"), None)["status"] == "blocked"
    assert seen == ["https://www.datalab.to"]
