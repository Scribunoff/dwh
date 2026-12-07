from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.empty import EmptyOperator
from airflow.exceptions import AirflowSkipException


from sql_step_operator import SQLStepOperator


SQL_DIR = os.path.join(os.path.dirname(__file__), "sql")


# ---------------------------------------------------------------------------
# 1. Определяем left_version_id и right_version_id
# ---------------------------------------------------------------------------
def resolve_watermark(**context) -> int:
    hook = PostgresHook(postgres_conn_id="postgres_dwh")
    
    # 1. Считаем правую границу (стабильная версия источников)
    wm_row = hook.get_first("""
        select min(t.version_id) 
        from (
            select mart_name, max(version_id) as version_id 
            from raw.etl_state
            where mart_name in ('a','b','a_fact')
            group by 1
        ) as t
    """)
    wm = wm_row[0] if wm_row else 0

    if wm is None:
        raise ValueError("Watermark is null — sources not loaded yet")

    # 2. Считаем левую границу (последняя версия в витрине)
    prev_row = hook.get_first("""
        select max(version_id) 
        from raw.etl_state
        where mart_name = 'dim_mart'
    """)    
    prev = prev_row[0] if prev_row else 0

    if prev is None:
        prev = 0

    # 3. ПРОВЕРКА: Если новых данных нет — скипаем DAG
    if wm <= prev:
        raise AirflowSkipException(
            f"Нет новых данных для обработки. "
            f"Текущая версия мартa ({prev}) >= версии источников ({wm})."
        )

    ti = context["ti"]
    ti.xcom_push(key="watermark", value=wm)
    ti.xcom_push(key="prev_watermark", value=prev)

    context["task_instance"].log.info(
        f"Watermark resolved: prev={prev}, current={wm}. "
        f"Delta window: ({prev}, {wm}]"
    )

    return wm


# ---------------------------------------------------------------------------
# 2. Шаги функций ETL: inc -> tl -> business 
# ---------------------------------------------------------------------------
WM = (
    "{{ ti.xcom_pull(task_ids='resolve_watermark', key='watermark') "
    "   | default(params.right_version_id, true) }}"
)
PREV_WM = (
    "{{ ti.xcom_pull(task_ids='resolve_watermark', key='prev_watermark') "
    "   | default(params.left_version_id, true) "
    "   | int(default=0) }}"
)

POSTFIX = "{{ params.postfix | default('', true) }}"

WRK_SCHEMA = (
    "{{ params.schema_work | default('raw') }}"    
)

MAX_DATE = '2999-12-31 00:00:00'

STEPS_INC = [
    dict(
        step_id="inc_a",
        schema=WRK_SCHEMA, table="inc_a",
        sql_file=os.path.join(SQL_DIR, "inc/inc_a.sql"),
        materialized=True,
        params={
            "left_version_id":  PREV_WM,
            "right_version_id": WM,
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["start"],
    ),
    dict(
        step_id="inc_b",
        schema=WRK_SCHEMA, table="inc_b",
        sql_file=os.path.join(SQL_DIR, "inc/inc_b.sql"),
        materialized=True,
        params={
            "left_version_id":  PREV_WM,
            "right_version_id": WM,
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_a"],
    ),
        dict(
        step_id="inc_b_snp_1",
        schema=WRK_SCHEMA, table="inc_b_snp_1",
        sql_file=os.path.join(SQL_DIR, "inc/inc_b_snp_1.sql"),
        materialized=True,
        params={
            "left_version_id":  PREV_WM,
            "right_version_id": WM,
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_b"],
    ),
        dict(
        step_id="inc_c_pre",
        schema=WRK_SCHEMA, table="inc_c_pre",
        sql_file=os.path.join(SQL_DIR, "inc/inc_c_pre.sql"),
        materialized=True,
        params={
            "left_version_id":  PREV_WM,
            "right_version_id": WM,
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_b_snp_1"],
    ),
        dict(
        step_id="inc_c",
        schema=WRK_SCHEMA, table="inc_c",
        sql_file=os.path.join(SQL_DIR, "inc/inc_c.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_c_pre"],
    ),
        dict(
        step_id="inc_a_b_c",
        schema=WRK_SCHEMA, table="inc_a_b_c",
        sql_file=os.path.join(SQL_DIR, "inc/inc_a_b_c.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_c"],
    ),
        dict(
        step_id="inc_d_pre",
        schema=WRK_SCHEMA, table="inc_d_pre",
        sql_file=os.path.join(SQL_DIR, "inc/inc_d_pre.sql"),
        materialized=True,
        params={
            "left_version_id":  PREV_WM,
            "right_version_id": WM,
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_a_b_c"],
    ),
        dict(
        step_id="inc_d",
        schema=WRK_SCHEMA, table="inc_d",
        sql_file=os.path.join(SQL_DIR, "inc/inc_d.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_d_pre"],
    ),
        dict(
        step_id="inc_fct_pre",
        schema=WRK_SCHEMA, table="inc_fct_pre",
        sql_file=os.path.join(SQL_DIR, "inc/inc_fct_pre.sql"),
        materialized=True,
        params={
            "left_version_id":  PREV_WM,
            "right_version_id": WM,
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_d"],
    ),
        dict(
        step_id="inc_fct",
        schema=WRK_SCHEMA, table="inc_fct",
        sql_file=os.path.join(SQL_DIR, "inc/inc_fct.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_fct_pre"],
    ),
        dict(
        step_id="inc_res",
        schema=WRK_SCHEMA, table="inc_res",
        sql_file=os.path.join(SQL_DIR, "inc/inc_res.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["inc_fct"],
    )
]

STEPS_TL = [
    dict(
        step_id="tl_a",
        schema=WRK_SCHEMA, table="tl_a",
        sql_file=os.path.join(SQL_DIR, "tl/tl_a.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_start"],
    ),
    dict(
        step_id="tl_b",
        schema=WRK_SCHEMA, table="tl_b",
        sql_file=os.path.join(SQL_DIR, "tl/tl_b.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_a"],
    ),
    dict(
        step_id="tl_c",
        schema=WRK_SCHEMA, table="tl_c",
        sql_file=os.path.join(SQL_DIR, "tl/tl_c.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_b"],
    ),
    dict(
        step_id="tl_a_fct",
        schema=WRK_SCHEMA, table="tl_a_fct",
        sql_file=os.path.join(SQL_DIR, "tl/tl_a_fct.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_c"],
    ),
    dict(
        step_id="tl_fct",
        schema=WRK_SCHEMA, table="tl_fct",
        sql_file=os.path.join(SQL_DIR, "tl/tl_fct.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_a_fct"],
    ),
    dict(
        step_id="tl_d",
        schema=WRK_SCHEMA, table="tl_d",
        sql_file=os.path.join(SQL_DIR, "tl/tl_d.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_fct"],
    ),
    dict(
        step_id="tl_res",
        schema=WRK_SCHEMA, table="tl_res",
        sql_file=os.path.join(SQL_DIR, "tl/tl_res.sql"),
        materialized=True,
        params={"max_date":MAX_DATE},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["tl_d"],
    )
]

STEPS_BUSINESS = [
    dict(
        step_id="step_1",
        schema=WRK_SCHEMA, table="step_1",
        sql_file=os.path.join(SQL_DIR, "business/step_1.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["business_start"],
    ),
    dict(
        step_id="step_2",
        schema=WRK_SCHEMA, table="step_2",
        sql_file=os.path.join(SQL_DIR, "business/step_2.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_1"],
    ),
    dict(
        step_id="step_3",
        schema=WRK_SCHEMA, table="step_3",
        sql_file=os.path.join(SQL_DIR, "business/step_3.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_2"],
    ),
    dict(
        step_id="step_4",
        schema=WRK_SCHEMA, table="step_4",
        sql_file=os.path.join(SQL_DIR, "business/step_4.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_3"],
    ),
    dict(
        step_id="step_5",
        schema=WRK_SCHEMA, table="step_5",
        sql_file=os.path.join(SQL_DIR, "business/step_5.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_4"],
    ),
    dict(
        step_id="step_final",
        schema=WRK_SCHEMA, table="step_final",
        sql_file=os.path.join(SQL_DIR, "business/step_final.sql"),
        materialized=True,
        params={
            "right_version_id": WM
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_5"],
    ),
    dict(
        step_id="step_del",
        schema=WRK_SCHEMA, table="step_del",
        sql_file=os.path.join(SQL_DIR, "business/step_del.sql"),
        materialized=True,
        params={
            "right_version_id": WM
        },
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_final"],
    ),
    dict(
        step_id="step_dlt",
        schema=WRK_SCHEMA, table="step_dlt",
        sql_file=os.path.join(SQL_DIR, "business/step_dlt.sql"),
        materialized=True,
        params={},
        postfix=POSTFIX,
        mode="create_table",
        depends_on=["step_del"],
    ),
    dict(
        step_id="dq_checks",
        schema=WRK_SCHEMA, table="dq_checks",
        sql_file=os.path.join(SQL_DIR, "business/dq_checks.sql"),
        materialized=False,
        params={},
        postfix=POSTFIX,
        mode="raw",         
        depends_on=["step_dlt"],
    ),
    dict(
        step_id="load_dlt",
        schema=WRK_SCHEMA, table="dim_mart",
        sql_file=os.path.join(SQL_DIR, "business/load_dlt.sql"),
        materialized=False,
        params={},
        postfix=POSTFIX,
        mode="insert",
        depends_on=["dq_checks"],
    ),
    dict(
        step_id="delete_state",
        schema=WRK_SCHEMA, table="etl_state",
        sql_file=os.path.join(SQL_DIR, "business/delete_state.sql"),
        materialized=False,
        params={},
        postfix=POSTFIX,
        mode="delete",
        depends_on=["load_dlt"],
    ),
    dict(
        step_id="load_state",
        schema=WRK_SCHEMA, table="etl_state",
        sql_file=os.path.join(SQL_DIR, "business/load_state.sql"),
        materialized=False,
        params={},
        postfix=POSTFIX,
        mode="insert",
        depends_on=["delete_state"],
    )
]


# ---------------------------------------------------------------------------
# 3. DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id="pure_sql_mart",
    description="SCD2 mart build: sources -> tl_res -> mart (append-only)",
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
    tags=["dwh", "scd2", "append_only", "pure"],
    params={"left_version_id": None, "right_version_id": None, "postfix":"", "schema_work":"raw"},
) as dag:

    resolve_watermark = PythonOperator(
        task_id="resolve_watermark",
        python_callable=resolve_watermark,
        retries=0,                    
        priority_weight=100,          
    )

    tasks: dict[str, SQLStepOperator] = {}

    start = EmptyOperator(task_id="start")

    tasks["start"] = start

    for s in STEPS_INC:
        tasks[s["step_id"]] = SQLStepOperator(
            task_id=s["step_id"],
            postgres_conn_id="postgres_dwh",
            p_step_name=s["table"],
            p_schema_name=s["schema"],
            p_sql_file=s["sql_file"],
            p_materialized_flg=s["materialized"],
            p_analyze_flg=s["materialized"],  
            p_postfix=s["postfix"],
            p_params=s["params"],
            p_write_mode=s["mode"],
        )

    for s in STEPS_INC:
        for parent in s["depends_on"]:
            tasks[parent] >> tasks[s["step_id"]]


    tl_start = EmptyOperator(task_id="tl_start")

    tasks["tl_start"] = tl_start

    for s in STEPS_TL:
        tasks[s["step_id"]] = SQLStepOperator(
            task_id=s["step_id"],
            postgres_conn_id="postgres_dwh",
            p_step_name=s["table"],
            p_schema_name=s["schema"],
            p_sql_file=s["sql_file"],
            p_materialized_flg=s["materialized"],
            p_analyze_flg=s["materialized"],  
            p_postfix=s["postfix"],
            p_params=s["params"],
            p_write_mode=s["mode"],
        )

    for s in STEPS_TL:
        for parent in s["depends_on"]:
            tasks[parent] >> tasks[s["step_id"]]


    business_start = EmptyOperator(task_id="business_start")

    tasks["business_start"] = business_start

    for s in STEPS_BUSINESS:
        tasks[s["step_id"]] = SQLStepOperator(
            task_id=s["step_id"],
            postgres_conn_id="postgres_dwh",
            p_step_name=s["table"],
            p_schema_name=s["schema"],
            p_sql_file=s["sql_file"],
            p_materialized_flg=s["materialized"],
            p_analyze_flg=s["materialized"], 
            p_postfix=s["postfix"],
            p_params=s["params"],
            p_write_mode=s["mode"],
        )

    for s in STEPS_BUSINESS:
        for parent in s["depends_on"]:
            tasks[parent] >> tasks[s["step_id"]]

    resolve_watermark >> start
    tasks[STEPS_INC[-1]["step_id"]] >> tl_start
    tasks[STEPS_TL[-1]["step_id"]] >> business_start