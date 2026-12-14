PY := .venv/bin/python
export JAVA_HOME ?= $(shell /usr/libexec/java_home -v 21 2>/dev/null)

.PHONY: setup up extrair pipeline dashboards testes tudo down

setup:            ## cria o ambiente Python 3.12 com PySpark
	uv venv --python 3.12 .venv && uv pip install --python $(PY) -r requirements.txt

up:               ## sobe Postgres (5433) e Grafana (3001)
	docker compose up -d

extrair:          ## baixa o RREO das 27 capitais (incremental)
	$(PY) -m src.extrair --anos 2025 2026

pipeline:         ## landing -> bronze -> silver -> gold (Hive) -> Postgres
	$(PY) -m src.pipeline

dashboards:       ## regenera os JSON dos dashboards do Grafana
	$(PY) grafana/gerar_dashboards.py

testes:
	$(PY) -m pytest -q tests

tudo: up extrair pipeline

down:
	docker compose down
