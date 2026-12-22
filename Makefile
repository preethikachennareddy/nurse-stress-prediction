# Common tasks. `make help` lists them. Everything here also runs in CI (.github/workflows/ci.yml).
.DEFAULT_GOAL := help
PY ?= python3
E2E_ENV := MALFORMED_RATE=0.01 LATE_RATE=0 REPLAY_SPEED=4 SITES_FILE=sites.ci.json WEBHOOK_FAIL_FIRST=2 PRODUCER_SCHEMA_VERSIONS=2,3

.PHONY: help install lint typecheck fmt test test-java coverage check up down e2e data-quality k8s-up k8s-test backfill readme dashboards

help: ## list the targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

install: ## install Python dependencies, dev tools and the git hooks
	$(PY) -m pip install -r api/requirements.txt -r ml_model/requirements.txt -r data/requirements.txt \
		-r scripts/requirements.txt -r requirements-dev.txt
	pre-commit install

lint: ## ruff (Python) and Spotless (Java)
	$(PY) -m ruff check .
	cd flink-stress-data-processor && mvn -B -ntp -q spotless:check

fmt: ## fix what the linters can fix
	$(PY) -m ruff check --fix .
	cd flink-stress-data-processor && mvn -B -ntp -q spotless:apply

typecheck: ## mypy --strict on the API and the schema registry client
	$(PY) -m mypy

test: ## Python unit tests
	$(PY) -m pytest -q tests

test-java: ## Java unit + Flink mini-cluster tests (also JaCoCo and Spotless)
	cd flink-stress-data-processor && mvn -B -ntp verify

coverage: ## both test suites with coverage, written to reports/coverage.json
	$(PY) -m pytest -q --cov --cov-report=term --cov-report=json:coverage.json tests
	cd flink-stress-data-processor && mvn -B -ntp -q verify
	$(PY) scripts/coverage_summary.py --python coverage.json \
		--java flink-stress-data-processor/target/site/jacoco/jacoco.csv --out reports/coverage.json

check: lint typecheck test test-java ## everything CI checks before the end-to-end job
	$(PY) scripts/update_readme_results.py --check

up: ## start the whole stack (same as docker compose up --build -d)
	docker compose up --build -d

down: ## stop the stack and delete its volumes
	docker compose down -v

e2e: ## the CI end-to-end suite against a fresh stack with the CI settings
	$(E2E_ENV) docker compose up --build -d
	$(E2E_ENV) $(PY) scripts/integration_test.py
	$(E2E_ENV) $(PY) scripts/schema_evolution_test.py
	$(E2E_ENV) $(PY) scripts/model_lifecycle_test.py
	$(E2E_ENV) $(PY) scripts/runbook_drills.py
	$(E2E_ENV) $(PY) scripts/checkpoint_recovery_test.py
	$(E2E_ENV) $(PY) scripts/backfill_test.py

data-quality: ## check a training file against the data contract (DATA=/path/to/merged_data.csv)
	cd ml_model && $(PY) -m stress_ml.quality --data $(DATA) --out ../reports/data_quality.json

k8s-up: ## kind cluster + Flink Kubernetes Operator + Helm chart (needs images: docker compose build)
	deploy/kind/up.sh

k8s-test: ## Kubernetes smoke test against the kind cluster (operator status, pod deletions)
	$(PY) scripts/k8s_smoke_test.py

backfill: ## re-score late-event and failed-prediction windows still in Kafka (idempotent)
	$(PY) scripts/backfill.py

readme: ## rewrite the README results block from reports/*.json
	$(PY) scripts/update_readme_results.py

dashboards: ## regenerate the Grafana dashboards from infra/grafana/build_dashboards.py
	$(PY) infra/grafana/build_dashboards.py
