VENV = .venv-v2
PYTHON = $(VENV)/bin/python
PIP = $(VENV)/bin/pip
FREIGHT = $(VENV)/bin/freight-v2
BOOTSTRAP_PYTHON ?= python3.11
ARTIFACT_ROOT ?= artifacts/runs
FIXTURE_DIR ?= $(CURDIR)/.fixture
PORTFOLIO_DATA ?=

.PHONY: install test lint format-check fixture dbt dbt-snowflake workbook exchange-demo run export-portfolio clean

install:
	$(BOOTSTRAP_PYTHON) -m venv $(VENV)
	$(PIP) install --upgrade pip
	$(PIP) install -e '.[dev]'

test:
	$(PYTHON) -m pytest tests/ -q

lint:
	$(VENV)/bin/ruff check src tests scripts/load_snowflake.py scripts/validate_load.py scripts/snowflake_dbt.py

format-check:
	$(VENV)/bin/ruff format --check src tests scripts/load_snowflake.py scripts/validate_load.py scripts/snowflake_dbt.py

fixture:
	$(FREIGHT) build --seed-source TEST --rows 5000 --output "$(FIXTURE_DIR)"

# dbt models and tests over one fixture run's Parquet tables, on a local DuckDB file (not Snowflake)
dbt:
	$(PIP) install -q -e '.[dbt]'
	@run_dir=$$(ls -d "$(FIXTURE_DIR)"/test-*/ | head -1); \
	test -n "$$run_dir" || { echo "Run make fixture first" >&2; exit 2; }; \
	cd dbt && FREIGHT_RUN_DIR="$$run_dir" ../$(VENV)/bin/dbt build --profiles-dir .

# Same dbt project on Snowflake: load the run into RAW, build, then write evidence to docs/snowflake
# (marts pulled from Snowflake, parity with the DuckDB build, dbt query IDs). Needs SNOWFLAKE_ACCOUNT,
# SNOWFLAKE_USER and SNOWFLAKE_PRIVATE_KEY_FILE in the environment; not run in CI.
dbt-snowflake: dbt
	$(PIP) install -q -e '.[snowflake]'
	@run_dir=$$(ls -d "$(FIXTURE_DIR)"/test-*/ | head -1); \
	$(PYTHON) scripts/snowflake_dbt.py load --run-dir "$$run_dir" && \
	cd dbt && FREIGHT_RUN_DIR="$$run_dir" ../$(VENV)/bin/dbt build --target snowflake --profiles-dir . && \
	cd .. && $(PYTHON) scripts/snowflake_dbt.py evidence --output docs/snowflake

# Excel variance / accrual / exceptions workbook from one fixture run (synthetic data)
workbook:
	$(PIP) install -q -e '.[excel]'
	@run_dir=$$(ls -d "$(FIXTURE_DIR)"/test-*/ | head -1); \
	test -n "$$run_dir" || { echo "Run make fixture first" >&2; exit 2; }; \
	$(FREIGHT) workbook --run-dir "$$run_dir" --output results/freight_variance.xlsx

# Round trip with throwaway key and salt generated for this shell only (never written to disk)
exchange-demo:
	$(PIP) install -q -e '.[exchange]'
	@run_dir=$$(ls -d "$(FIXTURE_DIR)"/test-*/ | head -1); \
	test -n "$$run_dir" || { echo "Run make fixture first" >&2; exit 2; }; \
	export FREIGHT_EXCHANGE_KEY=$$($(PYTHON) -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())'); \
	export FREIGHT_EXCHANGE_SALT=$$($(PYTHON) -c 'import secrets; print(secrets.token_hex(16))'); \
	$(FREIGHT) exchange-export --run-dir "$$run_dir" --output results/exchange/outbound && \
	$(FREIGHT) exchange-import --exchange-dir results/exchange/outbound --source-run-dir "$$run_dir" --output results/exchange/inbound

run:
	$(FREIGHT) build --seed-source TEST --rows 5000 --output $(ARTIFACT_ROOT)

export-portfolio:
	@test -n "$(PORTFOLIO_DATA)" || (echo "Set PORTFOLIO_DATA to the portfolio's public/data/freight/v2 directory" >&2; exit 2)
	$(FREIGHT) export-portfolio --artifact-root $(ARTIFACT_ROOT) --run accepted --output "$(PORTFOLIO_DATA)"

clean:
	rm -rf -- .venv-v2 .pytest_cache .ruff_cache
