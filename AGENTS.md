# Datalab Airflow system tests

Use Dag in prose. The live suite lives in `dags/`, the runner and reporting in `src/`, and the Pages site in `site/`. Use `uv sync --locked` and `make check` locally. `make fmt` formats Python, and `actionlint` checks workflows. Set `SMOKE_AIRFLOW` to run the loopback runtime tests against an installed provider.

Production reports and alerts use allowlisted status and version metadata. Keep credentials, raw Airflow logs, documents, and balances out of Actions artifacts, issues, and Pages. Keep the workflow package pins explicit.

Use Conventional Commits for commit messages and pull request titles, e.g. `feat(ci): add Airflow compatibility checks`.
