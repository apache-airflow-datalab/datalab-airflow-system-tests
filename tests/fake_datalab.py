"""Loopback HTTP fixture for running the actual provider and SDK without credits."""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

TITLE = "Datalab Airflow Smoke Test"
RESULTS = {
    "convert": {"markdown": f"# {TITLE}", "page_count": 1, "checkpoint_id": "checkpoint-test"},
    "extract": {"extraction_schema_json": {"title": TITLE}},
    "segment": {"segmentation_results": {"segments": [{"name": "Summary", "page_range": "0-0"}]}},
}
PIPELINE = {
    "pipeline_id": "pl_smoke",
    "execution_id": "run-smoke",
    "status": "completed",
    "steps": [{"step_index": 0, "step_type": "parse", "status": "completed"}],
}


class DatalabServer(ThreadingHTTPServer):
    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), Handler)
        self.balance: object = 100
        self.limits: dict[str, Any] = {
            "api_key_spend_limit_cents": None,
            "api_key_spend_remaining_cents": None,
        }
        self.submissions: list[str] = []
        self.failed: str | None = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_port}"


class Handler(BaseHTTPRequestHandler):
    server: DatalabServer

    def respond(self, status: int, result: dict[str, Any]) -> None:
        body = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:
        data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        job = self.path.removeprefix("/api/v1/")
        valid_input = b"%PDF-1.4" in data
        if self.headers.get("X-API-Key") != "local-test-key" or not valid_input:
            self.respond(400, {"error": "Unexpected credentials or test input"})
            return
        self.server.submissions.append(job)
        if job == "pipelines/pl_smoke/run":
            self.respond(200, {**PIPELINE, "status": "running", "steps": []})
        elif job in RESULTS:
            self.respond(
                200,
                {
                    "success": True,
                    "request_id": f"{job}-1",
                    "request_check_url": f"{self.server.url}/api/v1/{job}/{job}-1",
                },
            )
        else:
            self.respond(404, {})

    def do_GET(self) -> None:
        if self.headers.get("X-API-Key") != "local-test-key":
            self.respond(401, {})
        elif self.path == "/api/v1/account/credits":
            self.respond(200, {"credits_remaining_cents": self.server.balance, **self.server.limits})
        elif self.path == "/api/v1/pipelines/executions/run-smoke":
            self.respond(200, PIPELINE)
        else:
            job = self.path.split("/")[3]
            if job == self.server.failed:
                self.respond(200, {"status": "complete", "success": False, "error": "Synthetic failure"})
            elif job in RESULTS:
                self.respond(200, {"status": "complete", "success": True, **RESULTS[job]})
            else:
                self.respond(404, {})

    def log_message(self, format: str, *args: Any) -> None:
        pass
