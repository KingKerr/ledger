test:
	pytest -q
lint:
	ruff check .
up:
	dagster dev -m ledger.definitions