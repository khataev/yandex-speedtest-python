.PHONY: check lint format mypy

check:
	uv run --locked ruff check .
	uv run --locked ruff format --check .
	uv run --locked mypy --strict .

lint:
	uv run --locked ruff check . --fix

format:
	uv run --locked ruff format .
	
