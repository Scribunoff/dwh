from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from sql_step_operator import SQLStepOperator

SCRIPTS_DIR = "/opt/airflow/scripts"

default_args = {
    "owner": "admin",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="scratch_dim_mart",
    description="scd2 mart",
    start_date=datetime(2024, 1, 1),
    schedule=None,                # only manual trigger
    catchup=False,
    max_active_runs=1,
    tags=["seed", "raw", "mart"],
    default_args=default_args,
    params={
        "mode": "full",           # full | incremental | verify
        "n_entities": 10000,
        "pct_changed": 0.05,
    },
) as dag:

    first_step = SQLStepOperator(
        task_id="first_step",
        postgres_conn_id="postgres_dwh",
        p_step_name='step_a',
        p_schema_name='raw',
        p_sql_text="""
                SELECT 
                    a.pk,
                    b.pk as b_pk
                FROM raw.v_snp_a as a
                INNER JOIN raw.v_snp_b as b
                on 1=1
                    and a.pk = b.pk;
        """,
        p_materialized_flg=True,
        p_analyze_flg=True,
        p_postfix='123'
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

    first_step  >> verify