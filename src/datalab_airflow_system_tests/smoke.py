"""Run a real Dag with a fresh Airflow scheduler, worker and triggerer."""

import json
import os
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing
from http.client import HTTPException
from pathlib import Path
from typing import Any, NoReturn
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

DAG_ID = "datalab_smoke"
RUN_ID = "system_smoke"
TASKS = ("convert", "extract", "segment", "pipeline", "verify")
PRODUCTION_URL = "https://www.datalab.to"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> NoReturn:
        raise ValueError("Credit endpoint redirected")


def get_credits(host: str, api_key: str) -> tuple[int, int | None]:
    request = Request(f"{host}/api/v1/account/credits", headers={"X-API-Key": api_key})
    with build_opener(NoRedirect()).open(request, timeout=15) as response:
        data = json.load(response)
    if not isinstance(data, dict):
        raise ValueError("Invalid credit response")
    cents = data.get("credits_remaining_cents")
    if type(cents) is not int or cents < 0:
        raise ValueError("Invalid credit balance")
    limit = data.get("api_key_spend_limit_cents", False)
    remaining = data.get("api_key_spend_remaining_cents", False)
    if limit is None and remaining is None:
        return cents, None
    if type(limit) is not int or type(remaining) is not int or not 0 <= remaining <= limit or limit == 0:
        raise ValueError("Invalid key spending capacity")
    return cents, remaining


def write_document(path: Path) -> None:
    lines = (
        b"BT /F1 22 Tf 72 720 Td (Datalab Airflow Smoke Test) Tj "
        b"0 -48 Td /F1 16 Tf (Summary) Tj "
        b"0 -30 Td /F1 12 Tf (This synthetic document checks document processing.) Tj ET"
    )
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792]"
        b" /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Length %d >>\nstream\n%s\nendstream" % (len(lines), lines),
    ]
    pdf = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, obj in enumerate(objects, 1):
        offsets.append(len(pdf))
        pdf.extend(b"%d 0 obj\n%s\nendobj\n" % (number, obj))
    start = len(pdf)
    pdf.extend(b"xref\n0 6\n0000000000 65535 f \n")
    for offset in offsets:
        pdf.extend(b"%010d 00000 n \n" % offset)
    pdf.extend(b"trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % start)
    path.write_bytes(pdf)


def run_dag(airflow: Path, home: Path, host: str, key: str, pipeline: str) -> dict[str, Any]:
    home.mkdir(mode=0o700, parents=True, exist_ok=False)
    document = home / "synthetic.pdf"
    write_document(document)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    db_file = home / "airflow.db"
    env = {name: value for name, value in os.environ.items() if not name.startswith("AIRFLOW")}
    env.pop("DATALAB_API_KEY", None)
    env.update(
        PATH=f"{airflow.parent}{os.pathsep}{env.get('PATH', '')}",
        AIRFLOW_HOME=str(home),
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=f"sqlite:///{db_file}",
        AIRFLOW__CORE__EXECUTOR="LocalExecutor",
        AIRFLOW__CORE__PARALLELISM="4",
        AIRFLOW__CORE__LOAD_EXAMPLES="False",
        AIRFLOW__CORE__DAGS_FOLDER=str(Path("dags").resolve()),
        AIRFLOW__CORE__EXECUTION_API_SERVER_URL=f"http://127.0.0.1:{port}/execution/",
        AIRFLOW__API__HOST="127.0.0.1",
        AIRFLOW__API__PORT=str(port),
        AIRFLOW__API__WORKERS="1",
        AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK="False",
        AIRFLOW_CONN_DATALAB_DEFAULT=json.dumps(
            {
                "conn_type": "datalab",
                "host": host,
                "password": key,
                "extra": {"timeout": 30},
            }
        ),
        SMOKE_DOCUMENT=str(document),
        SMOKE_OUTPUT=(home / "output" / "converted.json").as_uri(),
        DATALAB_PIPELINE_ID=pipeline,
    )
    with (home / "airflow.log").open("w") as log:
        server = subprocess.Popen(
            [str(airflow), "standalone"],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            deadline = time.monotonic() + 360
            while time.monotonic() < deadline and server.poll() is None:
                try:
                    with closing(sqlite3.connect(f"{db_file.as_uri()}?mode=ro", uri=True)) as db:
                        ready = db.execute("SELECT 1 FROM dag WHERE dag_id = ?", (DAG_ID,)).fetchone()
                    if ready:
                        break
                except sqlite3.OperationalError:
                    pass  # Standalone is still migrating and parsing the Dag.
                time.sleep(2)
            else:
                return {"status": "fail", "diagnostic": "airflow-startup"}
            for command in (["unpause", DAG_ID], ["trigger", "-r", RUN_ID, DAG_ID]):
                subprocess.run(
                    [str(airflow), "dags", *command],
                    env=env,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    check=True,
                    timeout=45,
                )
            return watch_run(db_file, server)
        finally:
            stop_airflow(server)


def stop_airflow(server: subprocess.Popen[bytes]) -> None:
    # Standalone handles SIGINT by stopping its components and joining their threads.
    server.send_signal(signal.SIGINT)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        server.poll()
        try:
            os.killpg(server.pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.2)
    try:
        os.killpg(server.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    server.wait()


def watch_run(db_file: Path, server: subprocess.Popen[bytes]) -> dict[str, Any]:
    deadline = time.monotonic() + 600
    with closing(sqlite3.connect(f"{db_file.as_uri()}?mode=ro", uri=True)) as db:
        instances: dict[str, tuple[str, float | None]] = {}
        deferred = False
        status = None
        while time.monotonic() < deadline and server.poll() is None:
            status_row = db.execute(
                "SELECT state FROM dag_run WHERE dag_id = ? AND run_id = ?",
                (DAG_ID, RUN_ID),
            ).fetchone()
            instances = {
                task_id: (state, duration)
                for task_id, state, duration in db.execute(
                    "SELECT task_id, state, duration FROM task_instance WHERE dag_id = ? AND run_id = ?",
                    (DAG_ID, RUN_ID),
                )
            }
            deferred = (
                deferred
                or db.execute(
                    "SELECT 1 FROM log WHERE dag_id = ? AND run_id = ? AND task_id = 'segment' AND event = 'deferred'",
                    (DAG_ID, RUN_ID),
                ).fetchone()
                is not None
            )
            status = status_row[0] if status_row else None
            if status in {"success", "failed"}:
                break
            time.sleep(2)
    checks = {
        task: {
            "status": {
                "success": "pass",
                "failed": "fail",
                "upstream_failed": "skipped",
            }.get(instances.get(task, ("", None))[0], "incomplete"),
            "seconds": instances.get(task, ("", None))[1],
        }
        for task in TASKS
    }
    resumed = deferred and checks["segment"]["status"] == "pass"
    checks["defer_resume"] = {"status": "pass" if resumed else "fail", "seconds": None}
    if status == "success" and all(check["status"] == "pass" for check in checks.values()):
        return {"status": "pass", "checks": checks}
    diagnostic = {"success": "deferral-or-task-check", "failed": "dag-failed"}.get(
        status or "", "dag-timeout"
    )
    return {"status": "fail", "diagnostic": diagnostic, "checks": checks}


def valid_host(host: str) -> bool:
    try:
        url = urlsplit(host)
        port = url.port
    except ValueError:
        return False
    if (
        not url.hostname
        or url.username is not None
        or url.password is not None
        or url.path
        or "?" in host
        or "#" in host
    ):
        return False
    return url.scheme == "https" or (
        url.scheme == "http" and url.hostname == "127.0.0.1" and port is not None
    )


def api_credentials() -> tuple[str, str]:
    host = (os.environ.get("DATALAB_HOST", "").strip() or PRODUCTION_URL).rstrip("/")
    key = os.environ.get("DATALAB_API_KEY", "").strip()
    return host, key


def check_credits(host: str, key: str, *, private: bool = False) -> dict[str, str]:
    if not key or not valid_host(host):
        return {"status": "fail", "diagnostic": "configuration", "credit": "unknown"}
    try:
        thresholds = json.loads(os.environ["CREDIT_THRESHOLDS"])
        minimum, warning = thresholds["minimum"], thresholds["low"]
        if type(minimum) is not int or type(warning) is not int or not 0 < minimum <= warning:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        return {
            "status": "fail",
            "diagnostic": "credit-thresholds",
            "credit": "unknown",
        }
    try:
        team, remaining = get_credits(host, key)
    except (OSError, HTTPException, ValueError):
        return {"status": "fail", "diagnostic": "credit-check", "credit": "unknown"}

    def level(amount: int) -> str:
        return "blocked" if amount < minimum else "low" if amount < warning else "healthy"

    levels = {"team": level(team), "key": "unlimited" if remaining is None else level(remaining)}
    if private:
        return levels
    if "blocked" in levels.values():
        return {"status": "blocked", "diagnostic": "insufficient-credit", "credit": "low"}
    return {"credit": "low" if "low" in levels.values() else "healthy"}


def smoke(airflow: Path, logs: Path | None) -> dict[str, Any]:
    pipeline = os.environ.get("DATALAB_PIPELINE_ID", "").strip()
    if not pipeline:
        return {"status": "fail", "diagnostic": "configuration", "credit": "unknown"}
    host, key = api_credentials()
    preflight = check_credits(host, key)
    if "status" in preflight:
        return preflight
    credit = preflight["credit"]
    try:
        if logs is None:
            with tempfile.TemporaryDirectory(prefix="datalab-smoke-", ignore_cleanup_errors=True) as tmp:
                result = run_dag(airflow, Path(tmp) / "airflow", host, key, pipeline)
        else:
            result = run_dag(airflow, logs.resolve(), host, key, pipeline)
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError):
        return {"status": "fail", "diagnostic": "airflow-runtime", "credit": credit}
    return {**result, "credit": credit}
