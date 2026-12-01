from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.empty import EmptyOperator


from my_ops import SQLStepOperator


SQL_DIR = os.path.join(os.path.dirname(__file__), "sql")


# ---------------------------------------------------------------------------
# 1. Определяем left_version_id и right_version_id
# ---------------------------------------------------------------------------
def resolve_watermark(**context) -> int:
    hook = PostgresHook(postgres_conn_id="postgres_dwh")
    row = hook.get_first("""
        select min(version_id) 
        from raw.etl_state
        where mart_name in ('a','b','c','d','a_fact')
    """)
    wm = row[0] if row else None
    if wm is None:
        raise ValueError("watermark is null — sources not loaded yet")

    ti = context["ti"]
    ti.xcom_push(key="watermark", value=wm)

    # left/right для дельты: [prev_wm, wm)
    # prev_wm берём из последнего успешного прогона этого DAG
    prev = ti.xcom_pull(
        task_ids="resolve_watermark",
        key="watermark",
        include_prior_dates=True,
    )
    ti.xcom_push(key="prev_watermark", value=prev)
    return wm


# ---------------------------------------------------------------------------
# 2. Шаги функций ETL: inc -> tl -> business 
# ---------------------------------------------------------------------------
STEPS = [
    dict(
        step_id="build_tl_a",
        schema="raw", table="tl_a",
        sql_file=os.path.join(SQL_DIR, "tl_a.sql"),
        materialized=True,
        params={
            "left_version_id":  "{{ ti.xcom_pull(task_ids='resolve_watermark', key='prev_watermark') | int(default=0) }}",
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=[],
    ),
    dict(
        step_id="build_tl_b",
        schema="raw", table="tl_b",
        sql_file=os.path.join(SQL_DIR, "tl_b.sql"),
        materialized=True,
        params={
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=["build_tl_a"],
    ),
    dict(
        step_id="build_tl_c",
        schema="raw", table="tl_c",
        sql_file=os.path.join(SQL_DIR, "tl_c.sql"),
        materialized=True,
        params={
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=["build_tl_b"],
    ),
    dict(
        step_id="build_tl_d",
        schema="raw", table="tl_d",
        sql_file=os.path.join(SQL_DIR, "tl_d.sql"),
        materialized=True,
        params={
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=["build_tl_a"],
    ),
    dict(
        step_id="build_tl_fct",
        schema="raw", table="tl_fct",
        sql_file=os.path.join(SQL_DIR, "tl_fct.sql"),
        materialized=True,
        params={
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=["build_tl_a"],
    ),
    dict(
        step_id="build_tl_res",
        schema="raw", table="tl_res",
        sql_file=os.path.join(SQL_DIR, "tl_res.sql"),
        materialized=True,
        params={},
        depends_on=["build_tl_a", "build_tl_b", "build_tl_c",
                    "build_tl_d", "build_tl_fct"],
    ),
    dict(
        step_id="compute_mart",
        schema="dds", table="mart_delta",
        sql_file=os.path.join(SQL_DIR, "mart_delta.sql"),
        materialized=True,
        params={
            "branch_cd": "branch_b",
            "ds":        "{{ ds }}",
        },
        depends_on=["build_tl_res"],
    ),
    dict(
        step_id="tombstone_append",
        schema="dds", table="mart",
        sql_file=os.path.join(SQL_DIR, "mart_tombstone.sql"),
        materialized=True,
        params={
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=["compute_mart"],
    ),
    dict(
        step_id="mart_append_actual",
        schema="dds", table="mart",
        sql_file=os.path.join(SQL_DIR, "mart_append.sql"),
        materialized=True,
        params={
            "right_version_id": "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') | int }}",
        },
        depends_on=["tombstone_append"],
    ),
]


# ---------------------------------------------------------------------------
# 3. DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="mart_build",
    description="SCD2 mart build: sources -> tl_res -> mart (append-only)",
    schedule="@daily",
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
    tags=["dwh", "scd2", "append_only"],
) as dag:

    resolve_watermark = PythonOperator(
        task_id="resolve_watermark",
        python_callable=resolve_watermark,
        retries=0,                    # read-only, retry бессмыслен
        priority_weight=100,          # не ждать в очереди за тяжёлым SQL
    )

    tasks: dict[str, SQLStepOperator] = {}

    for s in STEPS:
        tasks[s["step_id"]] = SQLStepOperator(
            task_id=s["step_id"],
            postgres_conn_id="postgres_dwh",
            p_step_name=s["step_id"],
            p_schema_name=s["schema"],
            p_sql_file=s["sql_file"],
            p_materialized_flg=s["materialized"],
            p_analyze_flg=s["materialized"],   # analyze только для таблиц
            p_postfix=None,
            p_params=s["params"],
            # retries/retry_delay наследуются из default_args
        )
        resolve_watermark >> tasks[s["step_id"]]

    for s in STEPS:
        for parent in s["depends_on"]:
            tasks[parent] >> tasks[s["step_id"]]