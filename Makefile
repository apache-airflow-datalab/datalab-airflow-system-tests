.PHONY: fmt lint typecheck test check

fmt:
	uv run ruff format .

lint:
	uv run ruff format --check .
	uv run ruff check .

typecheck:
	uv run mypy --strict src

test:
	uv run pytest -q

check: lint typecheck test
