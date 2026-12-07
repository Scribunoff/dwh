# Incremental SCD2 Benchmark: RDBMS vs. Lakehouse vs. Cloud DWH

An engineering sandbox and comparative study exploring **Slowly Changing Dimensions Type 2 (SCD2)** implementations across different modern data architectures. 

The goal of this project is to benchmark and compare **performance, idempotency, late-arriving data handling, and maintenance overhead** when implementing incremental SCD2 pipelines across traditional relational engines, open table formats (Lakehouse), and cloud data warehouses.

---

## Architecture & Implementations

The repository compares multiple ways of building the exact same business entity (`SCD2` historical tracking) orchestrated via **Apache Airflow** and containerized with **Docker Compose**:

| # | Engine / Paradigm | Implementation Approach | Key Focus Areas | Status |
| :--- | :--- | :--- | :--- | :--- |
| **1** | **PostgreSQL (RDBMS / MPP-style)** | Pure SQL (`INSERT-UPDATE` transactions) | Indexing, surrogate keys, transaction isolation, late-arriving records | Finished |
| **2** | **PostgreSQL + dbt** | `dbt snapshot` & custom incremental models | Declarative state management, automated `dbt test` data quality gates | In Progress |
| **3** | **Lakehouse (Spark + Open Table Format)** | PySpark incremental merge (`Delta` / `Iceberg`) | Partition pruning, copy-on-write vs. merge-on-read, file compaction | Planned |
| **4** | **Lakehouse + dbt** | `dbt-spark` incremental / snapshot strategy | Unified transformation layer over object storage | Planned |
| **5** | **Snowflake (Cloud DWH)** | `dbt-snowflake` (`dbt snapshot` + clustering) | Micro-partition pruning, Warehouse compute sizing, query profile tuning | Planned |

---

## Tech Stack

* **Orchestration:** Apache Airflow
* **Transformation & Testing:** dbt (Data Build Tool)
* **Storage & Compute:** PostgreSQL, Apache Spark, Lakehouse (Delta/Iceberg), Snowflake
* **Infrastructure & Automation:** Docker, Docker Compose, GNU Make

---

## Project Structure

```text
├── airflow/          # Airflow configuration and environment setup
├── dags/             # Orchestration DAGs for ETL/ELT and SCD2 runs
├── dbt/              # dbt models, snapshots, incrementals and data quality tests
├── infr/             # Infrastructure definitions and service configs
├── infr-scripts/     # Initialization and healthcheck shell scripts
├── plugins/          # Custom Airflow operators/hooks
├── scripts/          # Pure SQL / Python data generation and reconciliation scripts
├── spark-scripts/    # PySpark jobs for Lakehouse SCD2 processing
├── docker-compose.yml
└── Makefile          # Single-command lifecycle management
```

---

## Quickstart

### 1. First-Time Initialization
Copy `.env.example` to `.env` (adjust credentials if needed) and bootstrap the entire stack:
```bash
cp .env.example .env
Copy `dbt/profiles_example.yml` to `dbt/profiles.yml` (adjust credentials if needed) and bootstrap the entire stack:
```bash
cp dbt/profiles_example.yml dbt/profiles.yml
make init
```

Verify that all containers and services are healthy:
```bash
make check-all
```

### 2. Daily Development Workflow
```bash
make up            # Start all services
make dbt-run       # Run dbt models and SCD2 snapshots
make dbt-test      # Execute data quality & integrity tests
make psql          # Connect directly to the PostgreSQL DWH instance
make logs-airflow  # Tail Airflow scheduler/webserver logs
make down          # Stop containers (persistent volumes preserved)
```

### 3. Clean Reset
To tear down all containers, volumes, and reinitialize from scratch:
```bash
make nuke && make init
```

---

## Key Engineering Questions Explored

## Key Engineering Questions Explored

* **Idempotency & Retries:** How each engine handles pipeline re-runs without corrupting `valid_from` / `valid_to` intervals or duplicating version history.
* **Deletion Tracking (`deleted_flg`):** Properly closing active historical intervals (`valid_to`) and capturing soft/hard source deletions via `deleted_flg` without losing auditability.
* **Late-Arriving Dimensions:** Handling out-of-order source updates without full table rebuilds.
* **Data Quality Gates:** Automated reconciliation checks (row counts, gap/overlap detection in `[valid_from, valid_to)` timelines, `deleted_flg` state consistency, and business key uniqueness).


---

## Roadmap

- [x] Dockerized local infrastructure (`Airflow` + `PostgreSQL` + `Makefile` automation)
- [x] Pure SQL incremental SCD2 implementation & reconciliation tests on PostgreSQL
- [x] `dbt custom incremental` SCD2 models on PostgreSQL
- [ ] PySpark & `dbt-spark` SCD2 implementation on Lakehouse format
- [ ] `dbt-snowflake` integration & benchmark comparison matrix
