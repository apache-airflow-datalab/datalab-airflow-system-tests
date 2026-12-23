<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/datalab-to/.github/main/profile/assets/logo-white.svg">
    <img alt="Datalab" src="https://raw.githubusercontent.com/datalab-to/.github/main/profile/assets/logo-black.svg" width="240">
  </picture>
</p>

<h1 align="center">Airflow provider system tests</h1>

<p align="center">
  <strong>Daily production smoke tests for the Apache Airflow Datalab provider.</strong>
</p>

<p align="center">
  <a href="https://www.datalab.to/">Datalab</a> ·
  <a href="https://docs.datalab.to/">Docs</a> ·
  <a href="https://github.com/apache-airflow-datalab/datalab-airflow-system-tests/actions/workflows/system-tests.yml">Workflow runs</a>
</p>

The Dag uses a synthetic one-page PDF to test conversion, extraction, segmentation, and saved pipeline execution on one Airflow and Python version. It verifies the local conversion result, checks the extracted title and named segment, and confirms the segment task defers and resumes.

## GitHub setup

1. Enable Actions and Issues. Set Pages' source to **GitHub Actions** and restrict the `production` and `github-pages` environments to `main`, the default branch. Allow Actions to write to `dashboard-history`, which the first report creates.
2. Fund a dedicated Datalab Team in the default data region and create an API key with a rolling 30-day spend limit. Budget for daily runs and any manual reruns. In that Team, publish a single-step Convert pipeline with Markdown output and Fast mode.
3. Add the secrets and variables below in **Settings → Secrets and variables → Actions**. Give the alert assignee access to the repository.

| Where | Kind | Name | Value |
| --- | --- | --- | --- |
| `production` environment | Secret | `DATALAB_API_KEY` | API key for the dedicated Team |
| `production` environment | Secret | `DATALAB_PIPELINE_ID` | Published `pl_…` pipeline ID |
| `production` environment | Secret | `CREDIT_THRESHOLDS` | Single-line JSON with positive integer amounts in cents, e.g. `{"minimum": 5, "low": 10}`. Set the warning threshold at or above the minimum. |
| Repository | Variable | `DATALAB_PROVIDER_VERSION` | Exact PyPI version of `apache-airflow-providers-datalab` |
| Repository | Variable | `ALERT_ASSIGNEE` | GitHub username without `@` |
| Repository | Variable | `PRODUCTION_ENABLED` | Set to `true` to enable runs |

Before enabling runs, use the local `credits` command below with the production key. Confirm it reports both Team and key status. A `credit-check` failure means the response is unavailable or invalid, including when either key field is missing.

Run **Datalab provider system tests** manually from Actions to verify the first report. The schedule runs daily at 08:23 UTC.

The workflow checks `GET /api/v1/account/credits` before submitting work. The smaller of the Team balance and the key’s remaining spending capacity determines whether a run can start. Unlimited keys use the Team balance alone. Below `minimum`, the run is blocked. Below `low`, the daily workflow alerts the owner. Missing or invalid credit data fails the check. Record the measured run cost and spend ceiling privately. Set the minimum above that cost and allow time to replenish.

## Dashboard and alerts

GitHub Pages shows the latest attempt, last pass, package versions, and seven days of results. The latest result goes stale after 36 hours. The `dashboard-history` branch stores sanitized results.

Failures and low credit have separate issues assigned to `ALERT_ASSIGNEE`. To identify the limiting budget privately, use the same key and thresholds in your local `.env` and run `uv run --env-file .env -m datalab_airflow_system_tests credits`. This checks both limits without submitting work. Top up the Team or review the key’s rolling limit, then rerun the daily workflow to verify recovery. A blocked run keeps any existing failure issue open until the Dag passes.

## Manual compatibility checks

In Actions, run **Datalab provider compatibility** from this repository’s `main` branch. It shares the production gate, credentials, credit check and concurrency group with daily runs. Each run submits billable work. Review the target before dispatching, since its code runs with the production key.

| Target | What runs |
| --- | --- |
| Exact Airflow 3 release candidate, e.g. `3.4.1rc2` | PyPI Airflow and Core RC with the configured released provider and pinned Datalab SDK |
| Full lowercase SHA from the first-parent history of [apache/airflow main](https://github.com/apache/airflow/commits/main/) | Airflow and the Datalab provider from that commit with its locked SDK. Choose a commit that includes the provider. |

Open the Actions run summary for the target, resolved versions and check results, including `defer_resume`. Installation errors appear in the install step. A blocked or failed check makes the manual run unsuccessful. Compatibility runs never update Pages, dashboard history or operational issues.

## Local testing

Use Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --locked
make check
actionlint
```

For the full suite, set `DATALAB_PROVIDER_VERSION` to the workflow's version and install the provider in a separate Airflow environment.

```bash
uv venv --python 3.12 .local/airflow
uv pip install --python .local/airflow/bin/python apache-airflow==3.4.1 \
  datalab-python-sdk==0.19.1 "apache-airflow-providers-datalab==$DATALAB_PROVIDER_VERSION"
SMOKE_AIRFLOW=.local/airflow/bin/airflow make check
```

You can install a local provider wheel and its dependencies in the same environment. The suite runs Airflow against a loopback test server and uses no Datalab credit.

For a live local run, copy `.env.example` to `.env` and fill in the key, pipeline ID, and credit thresholds. Set `DATALAB_HOST` to override the hosted API with another HTTPS origin or a loopback test server. Use `--logs .local/<new-directory>` to retain private Airflow logs.

```bash
uv run --env-file .env -m datalab_airflow_system_tests run
```
