# ============================================================
# Data Platform Pet Project — Makefile
# Compose V2 (docker compose, не docker-compose)
# Credentials: admin/admin везде
# ============================================================
.DEFAULT_GOAL := help
ifeq ($(OS),Windows_NT)
    export MSYS_NO_PATHCONV := 1
    export MSYS2_ARG_CONV_EXCL := *
endif
SHELL := /bin/bash

COMPOSE      := docker compose
AIRFLOW_RUN  := $(COMPOSE) run --rm airflow-webserver
PSQL_DWH     := $(COMPOSE) exec -T postgres psql -U admin -d dwh
PSQL_META    := $(COMPOSE) exec -T postgres psql -U admin -d postgres
MC_RUN       := $(COMPOSE) run --rm --entrypoint sh minio-init -c
MC_ALIAS     := mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null 2>&1

# ============================================================
# Help
# ============================================================
.PHONY: help
help: ## Показать доступные команды
	@echo "Доступные команды:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-28s\033[0m %s\n", $$1, $$2}'

# ============================================================
# Инициализация
# ============================================================
.PHONY: init
init: env dirs config validate build ## Полная инициализация (первый запуск)
	@echo " Запуск postgres + minio + minio-init..."
	@$(COMPOSE) up -d postgres minio minio-init
	@echo " Ожидание healthy postgres..."
	@for i in $$(seq 1 30); do \
		$(COMPOSE) exec -T postgres pg_isready -U admin >/dev/null 2>&1 && break; \
		sleep 1; \
	done
	@echo " Применение Liquibase..."
	@$(MAKE) liquibase-update
	@echo " Инициализация Airflow DB..."
	@$(MAKE) airflow-db-init
	@echo " Создание Airflow admin-пользователя..."
	@$(MAKE) airflow-users-create
	@$(MAKE) airflow-connections

	@echo " Запуск полного стека..."

	@$(COMPOSE) up -d
	@echo ""
	@echo " Готово:"
	@echo "   Airflow:  http://localhost:8080  (admin/admin)"
	@echo "   MinIO:    http://localhost:9001  (minioadmin/minioadmin)"
	@echo "   Superset: http://localhost:8088  (admin/admin)"

.PHONY: init-fresh
init-fresh: ## Полный сброс + init (УДАЛЯЕТ volumes!)
	@echo "⚠️  Это УДАЛИТ все данные (postgres-data, minio-data)."
	@read -p "Продолжить? [y/N] " ans; [ "$$ans" = "y" ] || exit 1
	@$(COMPOSE) down -v
	@$(MAKE) init

.PHONY: env
env: ## Создать .env из .env.example (если нет)
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		if [[ "$$(uname)" == "Linux" ]] || [[ "$$(uname)" == "Darwin" ]]; then \
			sed -i.bak "s/AIRFLOW_UID=50000/AIRFLOW_UID=$$(id -u)/" .env && rm -f .env.bak; \
		fi; \
		echo " .env создан (проверьте креды)"; \
	else \
		echo "→ .env уже существует"; \
	fi

.PHONY: dirs
dirs: ## Создать директории и права
	@mkdir -p dags logs plugins spark-scripts scripts benchmarks docs/adr \
		infr/liquibase/changelog/changes infr/superset infr/postgres
	@chmod -R 777 logs dags plugins 2>/dev/null || true

.PHONY: config
config: ## Создать конфиги (idempotent)
	@mkdir -p infr/liquibase/changelog/changes infr/postgres infr/superset
	@if [ ! -f infr/liquibase/liquibase.properties ]; then \
		printf 'url=jdbc:postgresql://postgres:5432/dwh\nusername=admin\npassword=admin\nchangeLogFile=changelog/db.changelog-master.yaml\nsearchPath=/liquibase/changelog\nlogLevel=INFO\n' \
		> infr/liquibase/liquibase.properties; \
		echo " liquibase.properties"; \
	fi
	@if [ ! -f infr/liquibase/changelog/db.changelog-master.yaml ]; then \
		printf 'databaseChangeLog:\n  - include:\n      file: changes/001-create-sources.sql\n      relativeToChangelogFile: true\n  - include:\n      file: changes/002-create-etl-state.sql\n      relativeToChangelogFile: true\n' \
		> infr/liquibase/changelog/db.changelog-master.yaml; \
		echo " db.changelog-master.yaml"; \
	fi
	@if [ ! -f infr/postgres/init.sql ]; then \
		printf 'CREATE DATABASE airflow;\nCREATE DATABASE dwh;\nCREATE DATABASE superset;\n\\connect dwh\nCREATE SCHEMA IF NOT EXISTS raw;\nCREATE SCHEMA IF NOT EXISTS staging;\nCREATE SCHEMA IF NOT EXISTS marts;\n' \
		> infr/postgres/init.sql; \
		echo " init.sql"; \
	fi
	@if [ ! -f infr/superset/superset_config.py ]; then \
		printf 'import os\nSECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "dev-secret-change-me")\nSQLALCHEMY_DATABASE_URI = "postgresql://admin:admin@postgres:5432/superset"\nWTF_CSRF_ENABLED = True\n' \
		> infr/superset/superset_config.py; \
		echo " superset_config.py"; \
	fi

# ============================================================
# Валидация
# ============================================================
.PHONY: validate
validate: ## Проверить compose + креды
	@$(COMPOSE) config >/dev/null && echo " compose valid"
	@$(COMPOSE) config | grep -q "POSTGRES_USER: admin" || (echo " POSTGRES_USER != admin"; exit 1)
	@$(COMPOSE) config | grep -q "POSTGRES_PASSWORD: admin" || (echo " POSTGRES_PASSWORD != admin"; exit 1)
	@echo " credentials OK"

.PHONY: check-mounts
check-mounts: ## Проверить bind-mount'ы (файлы, не директории)
	@for f in infr/postgres/init.sql infr/liquibase/liquibase.properties \
		infr/liquibase/changelog/db.changelog-master.yaml \
		infr/superset/superset_config.py; do \
		if [ -d "$$f" ]; then echo " $$f is a DIRECTORY (should be file)"; exit 1; fi; \
		if [ ! -f "$$f" ]; then echo " $$f missing"; exit 1; fi; \
		echo " $$f"; \
	done

# ============================================================
# Docker
# ============================================================
.PHONY: build
build: ## Собрать кастомные образы (airflow, superset)
	@$(COMPOSE) build airflow-webserver
	@$(COMPOSE) build superset 2>/dev/null || true

.PHONY: up
up: ## Запустить стек (без spark)
	@$(COMPOSE) up -d

.PHONY: up-spark
up-spark: ## Запустить стек + spark
	@$(COMPOSE) --profile spark up -d

.PHONY: down
down: ## Остановить (volumes сохраняются)
	@$(COMPOSE) down

.PHONY: down-hard
down-hard: ## Остановить + удалить volumes
	@$(COMPOSE) down -v

.PHONY: restart
restart: ## Перезапустить
	@$(COMPOSE) restart

.PHONY: ps
ps: ## Статус контейнеров
	@$(COMPOSE) ps

# ============================================================
# Логи
# ============================================================
.PHONY: logs logs-airflow logs-superset logs-spark logs-postgres logs-minio
logs: ## Логи всех сервисов
	@$(COMPOSE) logs -f --tail=100
logs-airflow: ## Логи Airflow
	@$(COMPOSE) logs -f --tail=100 airflow-webserver airflow-scheduler
logs-superset: ## Логи Superset
	@$(COMPOSE) logs -f --tail=100 superset
logs-spark: ## Логи Spark
	@$(COMPOSE) logs -f --tail=100 spark spark-worker
logs-postgres: ## Логи Postgres
	@$(COMPOSE) logs -f --tail=100 postgres
logs-minio: ## Логи MinIO
	@$(COMPOSE) logs -f --tail=100 minio

# ============================================================
# Liquibase
# ============================================================
.PHONY: liquibase-update liquibase-status liquibase-rollback
liquibase-update: ## Применить миграции к dwh
	@$(COMPOSE) run --rm liquibase

liquibase-status: ## Статус миграций
	@$(COMPOSE) run --rm liquibase status

liquibase-rollback: ## Откатить последний changeset
	@$(COMPOSE) run --rm liquibase rollback-count --count=1

# ============================================================
# Airflow
# ============================================================
.PHONY: airflow-db-init airflow-users-create airflow-connections airflow-db-check airflow-list-dags airflow-trigger airflow-shell 
airflow-db-init: ## Инициализация метабазы Airflow (run --rm)
	@$(AIRFLOW_RUN) airflow db init

airflow-users-create: ## Создать admin (idempotent)
	@$(AIRFLOW_RUN) airflow users create \
		--username admin --password admin \
		--firstname Admin --lastname User \
		--role Admin --email admin@example.com 2>&1 | \
		grep -vE "already exists" || true

airflow-connections: ## Создать Airflow connections из env vars
	@$(COMPOSE) run --rm airflow-webserver bash /opt/airflow/scripts/create_airflow_connections.sh

airflow-db-check: ## Проверить метабазу Airflow
	@$(COMPOSE) exec airflow-webserver airflow db check

airflow-list-dags: ## Список DAG'ов
	@$(COMPOSE) exec airflow-webserver airflow dags list

airflow-trigger: ## Триггернуть DAG: make airflow-trigger DAG=dag_manual_scd2
	@$(COMPOSE) exec airflow-webserver airflow dags trigger $(DAG)

airflow-shell: ## Shell в контейнере Airflow
	@$(COMPOSE) exec airflow-webserver bash

# ============================================================
# dbt (в venv внутри Airflow)
# ============================================================
DBT := $(COMPOSE) exec airflow-webserver /home/airflow/dbt-venv/bin/dbt
DBT_DIR := cd /opt/airflow/dbt &&

.PHONY: dbt-debug dbt-deps dbt-run dbt-test dbt-snapshot dbt-build dbt-docs
dbt-debug: ## Проверить подключение dbt
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt debug"

dbt-deps: ## Установить dbt-пакеты
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt deps"

dbt-run: ## dbt run
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt run"

dbt-test: ## dbt test
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt test"

dbt-snapshot: ## dbt snapshot (SCD2)
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt snapshot"

dbt-build: ## dbt build (run + test + snapshot)
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt build"

dbt-docs: ## dbt docs (запуск: make dbt-docs-serve)
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt docs generate"
	@echo " Запустите в отдельном терминале: make dbt-docs-serve"

.PHONY: dbt-docs-serve
dbt-docs-serve: ## Запустить dbt docs server на :8085
	@$(COMPOSE) exec airflow-webserver bash -c "$(DBT_DIR) /home/airflow/dbt-venv/bin/dbt docs serve --port 8085 --host 0.0.0.0"

# ============================================================
# Postgres
# ============================================================
.PHONY: psql psql-meta psql-superset
psql: ## psql к dwh
	@$(COMPOSE) exec postgres psql -U admin -d dwh

psql-meta: ## psql к postgres (default)
	@$(COMPOSE) exec postgres psql -U admin -d postgres

psql-superset: ## psql к superset metadata
	@$(COMPOSE) exec postgres psql -U admin -d superset

# ============================================================
# MinIO (через pgsty/mc)
# ============================================================
.PHONY: minio-ls minio-ls-lakehouse minio-ls-transport minio-du
minio-ls: ## Список бакетов
	@$(MC_RUN) "$(MC_ALIAS) && mc ls local"

minio-ls-lakehouse: ## Содержимое lakehouse-data
	@$(MC_RUN) "$(MC_ALIAS) && mc ls -r local/lakehouse-data"

minio-ls-transport: ## Содержимое transport-exchange (ТФС)
	@$(MC_RUN) "$(MC_ALIAS) && mc ls -r local/transport-exchange"

minio-du: ## Размеры бакетов
	@$(MC_RUN) "$(MC_ALIAS) && mc du local"

# # ============================================================
# # Данные
# # ============================================================
# .PHONY: generate-data
# generate-data: ## Сгенерировать синтетические данные
# 	@$(COMPOSE) exec airflow-webserver bash -c "cd /opt/airflow/scripts && python generate_data.py"

# # ============================================================
# # Бенчмарки
# # ============================================================
# .PHONY: bench-postgres bench-spark bench-all
# bench-postgres: ## EXPLAIN ANALYZE для SCD2 на Postgres
# 	@bash scripts/run_benchmarks.sh postgres

# bench-spark: ## Метрики Spark/Delta
# 	@bash scripts/run_benchmarks.sh spark

# bench-all: bench-postgres bench-spark ## Все бенчмарки

# ============================================================
# Spark (одноразовый smoke-test)
# ============================================================
.PHONY: spark-smoke
spark-smoke: ## Smoke-test Spark (временный контейнер)
	@mkdir -p spark-test
	@if [ ! -f spark-test/test.py ]; then \
		printf 'from pyspark.sql import SparkSession\nspark = SparkSession.builder.appName("smoke").getOrCreate()\nprint("count:", spark.range(0, 1000).count())\nprint("version:", spark.version)\nspark.stop()\n' \
		> spark-test/test.py; \
	fi
	@docker run --rm -v "$$PWD/spark-test":/tmp/work -w /tmp/work \
		deltaio/delta-docker:latest /opt/spark/bin/spark-submit test.py

# ============================================================
# Spark & Lakehouse
# ============================================================
SPARK_SUBMIT := $(COMPOSE) exec airflow-webserver spark-submit \
	--master spark://spark:7077 \
	--packages io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.7.3

.PHONY: lakehouse-init spark-mart
lakehouse-init: ## Перелить raw таблицы из Postgres в Delta Lake (MinIO)
	@$(SPARK_SUBMIT) /opt/airflow/spark-scripts/jobs/init_lakehouse.py

spark-mart: ## Запустить сборку dim_mart на PySpark вручную
	@$(SPARK_SUBMIT) /opt/airflow/spark-scripts/jobs/build_dim_mart.py

# ============================================================
# Trino (SQL over Lakehouse)
# ============================================================
.PHONY: trino-init trino-cli
trino-init: ## Зарегистрировать Delta-таблицы в Trino из infr/trino/init.sql
	@$(COMPOSE) exec -T trino trino --catalog lakehouse < infr/trino/init.sql

trino-cli: ## Открыть интерактивную SQL-консоль Trino
	@$(COMPOSE) exec trino trino --catalog lakehouse


# ============================================================
# Диагностика
# ============================================================
.PHONY: check-db check-airflow-db check-all
check-db: ## Проверить состояние dwh (роль, схемы, таблицы, changesets)
	@echo "=== Role admin ==="
	@$(PSQL_DWH) -c "SELECT current_user, current_database();" || (echo " role admin missing. Run: make init-fresh"; exit 1)
	@echo "=== Schemas ==="
	@$(PSQL_DWH) -c "\dn"
	@echo "=== Tables in raw ==="
	@$(PSQL_DWH) -c "\dt raw.*" || true
	@echo "=== Liquibase changesets ==="
	@$(PSQL_DWH) -c "SELECT id, exectype FROM databasechangelog ORDER BY orderexecuted;" 2>/dev/null || echo "(no databasechangelog)"
	@echo "=== DB size ==="
	@$(PSQL_DWH) -c "SELECT pg_size_pretty(pg_database_size('dwh'));"

check-airflow-db: ## Проверить метабазу Airflow
	@$(COMPOSE) exec airflow-webserver airflow db check \
		|| (echo " Airflow DB check failed"; exit 1)
	@echo " Airflow DB OK"

check-all: validate check-mounts check-db check-airflow-db ## Все проверки
	@echo " All checks passed"

# ============================================================
# Уборка
# ============================================================
.PHONY: clean
clean: ## Удалить временные артефакты (volumes не трогает)
	@rm -rf dbt/target dbt/logs logs/*.log benchmarks/raw spark-test/out
	@find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	@echo " cleaned"

.PHONY: nuke
nuke: down-hard clean ## ПОЛНЫЙ сброс (volumes + артефакты)
	@echo "Полный сброс выполнен. Для старта: make init"