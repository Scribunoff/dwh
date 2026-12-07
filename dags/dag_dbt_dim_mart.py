from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import os

def resolve_watermark(**context) -> int:
    params = context.get("params", {})
    wrk_schema = params.get("schema_work", "raw")
    postfix = params.get("postfix", "")

    manual_wm = params.get("right_version_id")
    manual_prev = params.get("left_version_id")

    hook = PostgresHook(postgres_conn_id="postgres_dwh")

    # 1. Правая граница
    if manual_wm is not None:
        wm = int(manual_wm)
    else:
        wm_row = hook.get_first(f"""
            select min(t.version_id) 
            from (
                select mart_name, max(version_id) as version_id 
                from {wrk_schema}.etl_state
                where mart_name in ('a','b','a_fact')
                group by 1
            ) as t
        """)
        wm = wm_row[0] if wm_row and wm_row[0] is not None else None

        if wm is None:
            raise ValueError("Watermark is null — sources not loaded yet")

    # 2. Левая граница
    if manual_prev is not None:
        prev = int(manual_prev)
    else:
        target_mart = f"dim_mart{postfix}"
        prev_row = hook.get_first(
            f"select max(version_id) from {wrk_schema}.etl_state where mart_name = %s",
            parameters=(target_mart,),
        )
        prev = prev_row[0] if prev_row and prev_row[0] is not None else 0

    # 3. ПРОВЕРКА: Если новых данных нет — скипаем DAG
    if wm <= prev:
        raise AirflowSkipException(
            f"Нет новых данных для обработки. "
            f"Текущая версия мартa ({prev}) >= версии источников ({wm})."
        )

    ti = context["ti"]
    ti.xcom_push(key="watermark", value=wm)
    ti.xcom_push(key="prev_watermark", value=prev)

    ti.log.info(f"Watermark resolved: prev={prev}, current={wm}. Delta window: ({prev}, {wm}]")
    return wm

DBT_BIN = os.getenv("DBT_EXECUTABLE_PATH", "/home/airflow/dbt-venv/bin/dbt")
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_VARS = (
    '{"wm": {{ ti.xcom_pull(task_ids="resolve_watermark", key="watermark") | int }}, '
    '"prev_wm": {{ ti.xcom_pull(task_ids="resolve_watermark", key="prev_watermark") | int }}, '
    '"postfix": {{ params.postfix | default("", true) | tojson }}, '
    '"wrk_schema": {{ params.schema_work | tojson }}, '
    '"max_date": "2999-12-31 00:00:00"}'
)


with DAG(
    dag_id="dbt_mart_sql",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "dwh",
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=30),
    },
    tags=["dwh", "scd2", "append_only", "dbt"],
    params={
        "postfix": "",
        "schema_work": "raw",
        "left_version_id": None,
        "right_version_id": None,
    },
) as dag:

    get_watermark = PythonOperator(
        task_id="resolve_watermark",
        python_callable=resolve_watermark,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"{DBT_BIN} deps --profiles-dir . --vars '{DBT_VARS}' && "
            f"{DBT_BIN} build --log-level debug --select +dim_mart source:raw.etl_state --profiles-dir . --vars '{DBT_VARS}'"
        ),
    )



    get_watermark >> dbt_build
