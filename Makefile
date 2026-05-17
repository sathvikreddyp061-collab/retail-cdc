SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE := docker compose -f infra/docker-compose.yml --env-file .env
PY := .venv/bin/python
PIP := .venv/bin/pip
DBT := .venv/bin/dbt

ifneq (,$(wildcard .env))
include .env
export
endif

## help: list targets
help:
	@grep -E '^## ' $(MAKEFILE_LIST) | sed -e 's/## //'

## venv: create local Python venv (needs Python 3.11 or 3.12 on PATH)
venv:
	@if [ ! -d .venv ]; then \
		for v in python3.12 python3.11 python3; do \
			if command -v $$v >/dev/null 2>&1; then \
				ver=$$($$v -c "import sys; print(f'{sys.version_info[0]}{sys.version_info[1]}')"); \
				if [ $$ver -ge 311 ] && [ $$ver -le 312 ]; then PYBIN=$$v; break; fi; \
			fi; \
		done; \
		if [ -z "$$PYBIN" ]; then \
			echo "ERROR: need Python 3.11 or 3.12 on PATH"; exit 1; \
		fi; \
		echo "creating venv with $$PYBIN"; $$PYBIN -m venv .venv; \
	fi
	@$(PIP) install --quiet --upgrade pip
	@$(PIP) install --quiet -e ".[dev]"
	@echo "venv ready ($$($(PY) --version))"

## env: copy .env.example -> .env if missing
env:
	@test -f .env || (cp .env.example .env && echo "wrote .env")

## up: boot Postgres source + downstream, Redpanda, Connect, MinIO, Spark, mock CDP
up: env
	$(COMPOSE) up -d
	@echo
	@echo "  Source Postgres : localhost:5435  (shop / shop)"
	@echo "  Dest Postgres   : localhost:5434  (destinations / destinations)"
	@echo "  Kafka Connect   : http://localhost:8083"
	@echo "  Redpanda Console: http://localhost:8088"
	@echo "  MinIO Console   : http://localhost:9001  (minioadmin / minioadmin)"
	@echo "  Mock CDP        : http://localhost:5050  (POST /v1/track)"
	@echo "  Spark Master    : http://localhost:8080"
	@echo "  Prometheus      : http://localhost:9090"
	@echo "  Grafana         : http://localhost:3001"
	@echo
	@echo "Next: make seed && make register && make mutate"

## down: stop everything
down:
	$(COMPOSE) down

## nuke: stop and wipe volumes (destructive)
nuke:
	$(COMPOSE) down -v

## ps: show running containers
ps:
	$(COMPOSE) ps

## logs: tail compose logs
logs:
	$(COMPOSE) logs -f --tail=100

## seed: write 100K customers + 5K products + 500K orders into source-pg
seed: venv
	$(PY) -m source.seed

## register: register the Debezium Postgres connector with Kafka Connect
register:
	@bash cdc/register.sh

## mutate: keep emitting live INSERT/UPDATE/DELETE forever (mutator service)
mutate: venv
	$(PY) -m source.mutator

## stream: submit the Spark bronze ingest job (Debezium → Iceberg)
stream:
	$(COMPOSE) exec -T spark /opt/spark/bin/spark-submit \
		--master "local[2]" \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
		--conf spark.pyspark.python=python3 \
		--conf spark.driver.memory=2g \
		/workspace/streaming/bronze.py

## dbt: refresh bronze → DuckDB, then run silver + gold dbt models
dbt: venv
	$(PY) -m scripts.refresh_bronze
	cd dbt && $(DBT) deps --profiles-dir .
	cd dbt && $(DBT) build --profiles-dir .

## dbt-docs: generate + serve dbt docs
dbt-docs: venv
	cd dbt && $(DBT) docs generate --profiles-dir .
	cd dbt && $(DBT) docs serve --profiles-dir . --port 8082

## rev-etl: sync gold marts → mock CDP webhook + downstream Postgres
rev-etl: venv
	$(PY) -m reverse_etl.worker

## dashboard: boot the Next.js merch dashboard (Vercel target)
dashboard:
	cd dashboard && npm install --silent && npm run dev

## test: run unit + integration tests (idempotency, schema evolution, CDC)
test: venv
	$(PY) -m pytest -q

## lint: ruff + mypy
lint: venv
	.venv/bin/ruff check .
	.venv/bin/mypy source streaming reverse_etl

## fmt: format with ruff
fmt: venv
	.venv/bin/ruff format .
	.venv/bin/ruff check --fix .

.PHONY: help venv env up down nuke ps logs seed register mutate stream dbt dbt-docs rev-etl dashboard test lint fmt
