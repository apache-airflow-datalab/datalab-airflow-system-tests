"""Live checks against a one-page synthetic document and a saved parse pipeline."""

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from airflow.providers.datalab.operators.datalab import (
    DatalabConvertOperator,
    DatalabExtractOperator,
    DatalabRunPipelineOperator,
    DatalabSegmentOperator,
)
from airflow.sdk import DAG, task

TITLE = "Datalab Airflow Smoke Test"
fixture = os.environ["SMOKE_DOCUMENT"]
output = os.environ["SMOKE_OUTPUT"]
pipeline_id = os.environ["DATALAB_PIPELINE_ID"]
common = {"wait_timeout": 240, "poll_interval": 5}


@task
def verify(
    converted: dict[str, Any],
    extracted: dict[str, Any],
    segmented: dict[str, Any],
    pipeline: dict[str, Any],
) -> None:
    if converted.get("output_path") != output or converted.get("content") is not None:
        raise ValueError("Convert did not return the expected compact storage reference")
    result = json.loads(Path(unquote(urlsplit(output).path)).read_text())
    if TITLE not in result["markdown"] or converted.get("page_count") != 1:
        raise ValueError("Stored conversion did not contain the expected one-page document")
    if extracted["content"]["title"].strip().casefold() != TITLE.casefold():
        raise ValueError("Extraction did not return the expected title")
    if not any(item.get("name") == "Summary" for item in segmented["content"]["segments"]):
        raise ValueError("Segmentation did not return the Summary segment")
    if pipeline.get("pipeline_id") != pipeline_id or pipeline.get("status") != "completed":
        raise ValueError("The configured pipeline did not complete")
    if not pipeline.get("steps"):
        raise ValueError("The saved pipeline ran without any steps")


with DAG(
    "datalab_smoke",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    default_args={"retries": 0},
) as dag:
    convert = DatalabConvertOperator(
        task_id="convert",
        file_path=fixture,
        output_path=output,
        options={"output_format": "markdown", "mode": "fast"},
        **common,
    )
    extract = DatalabExtractOperator(
        task_id="extract",
        file_path=fixture,
        options={
            "page_schema": json.dumps(
                {
                    "type": "object",
                    "properties": {"title": {"type": "string"}},
                    "required": ["title"],
                }
            ),
        },
        **common,
    )
    segment = DatalabSegmentOperator(
        task_id="segment",
        file_path=fixture,
        deferrable=True,
        options={
            "segmentation_schema": json.dumps(
                {
                    "segments": [{"name": "Summary", "description": "The section headed Summary"}],
                }
            )
        },
        **common,
    )
    pipeline = DatalabRunPipelineOperator(
        task_id="pipeline",
        pipeline_id=pipeline_id,
        file_path=fixture,
        **common,
    )
    verify(convert.output, extract.output, segment.output, pipeline.output)
