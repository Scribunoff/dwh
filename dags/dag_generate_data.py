"""
DAG: seed raw sources for the two-branch mart prototype.

Использование:
  1. Trigger DAG с params {"mode": "full", "n_entities": 10000}
     → очищает таблицы и заливает базовый срез (version_id=1).
  2. Trigger DAG с params {"mode": "incremental", "pct_changed": 0.05}
     → добавляет порцию изменений (новый version_id).
  3. Trigger с params {"mode": "verify"} — только показать счётчики.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

SCRIPTS_DIR = "/opt/airflow/scripts"

default_args = {
    "owner": "admin",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="generate_data",
    description="Seed raw sources (a, a_fact, b, c, d) + etl_state",
    start_date=datetime(2024, 1, 1),
    schedule=None,                # only manual trigger
    catchup=False,
    max_active_runs=1,
    tags=["seed", "raw", "pet-project"],
    default_args=default_args,
    params={
        "mode": "full",           # full | incremental | verify
        "n_entities": 10000,
        "pct_changed": 0.05,
    },
) as dag:

    generate = BashOperator(
        task_id="generate_data",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "python generate_data.py "
            "--mode {{ params.mode }} "
            "--n-entities {{ params.n_entities }} "
            "--pct-changed {{ params.pct_changed }}"
        ),
        append_env=True,
    )

    # Отдельный шаг для verify — видно в UI отдельным блоком
    verify = BashOperator(
        task_id="verify_counts",
        bash_command=(
            f"cd {SCRIPTS_DIR} && "
            "python generate_data.py --mode verify"
        ),
        append_env=True,
    )

    generate >> verify