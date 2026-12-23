from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.python import ExternalPythonOperator



def resolve_delta_watermark(params: dict) -> dict:
    import sys

    sys.path.append("/opt/airflow/spark-scripts")
    from common.spark_session import get_spark_session
    from pyspark.sql import functions as F

    postfix = params.get("postfix") or ""
    base_path = params.get("base_path") or "s3a://lakehouse-data"
    manual_wm = params.get("right_version_id")
    manual_prev = params.get("left_version_id")

    spark = get_spark_session("Resolve_Delta_Watermark")
    try:
        state_df = spark.read.format("delta").load(f"{base_path}/raw/etl_state")

        if manual_wm is not None:
            wm = int(manual_wm)
        else:
            sources = ["a", "b", "c", "d", "a_fact"]
            src_agg = (
                state_df.filter(F.col("mart_name").isin(sources))
                .groupBy("mart_name")
                .agg(F.max("version_id").alias("version_id"))
            )
            if src_agg.count() < len(sources):
                raise ValueError("Watermark is null — не все 5 источников загружены в Delta etl_state")
            wm = int(src_agg.agg(F.min("version_id")).collect()[0][0])

        if manual_prev is not None:
            prev = int(manual_prev)
        else:
            target_mart = f"dim_mart{postfix}"
            prev_row = (
                state_df.filter(F.col("mart_name") == target_mart)
                .agg(F.max("version_id"))
                .collect()[0][0]
            )
            prev = int(prev_row) if prev_row is not None else 0

        if wm <= prev:
            raise AirflowSkipException(
                f"Нет новых данных для обработки в Delta. Версия ({prev}) >= источников ({wm})."
            )

        return {"watermark": wm, "prev_watermark": prev}
    finally:
        spark.stop()



with DAG(
    dag_id="spark_delta_mart",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "dwh",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["dwh", "scd2", "lakehouse", "spark", "delta"],
    params={
        "postfix": "",
        "base_path": "s3a://lakehouse-data",
        "left_version_id": None,
        "right_version_id": None,
    },
) as dag:

    get_watermark = ExternalPythonOperator(
        task_id="resolve_watermark",
        python="/home/airflow/spark-venv/bin/python",
        python_callable=resolve_delta_watermark,
        op_kwargs={"params": "{{ params }}"},
    )

    build_mart = SparkSubmitOperator(
        task_id="spark_build_dim_mart",
        conn_id="spark_default",
        application="/opt/airflow/spark-scripts/jobs/build_dim_mart.py",
        packages="io.delta:delta-spark_2.12:3.2.0,org.apache.hadoop:hadoop-aws:3.3.4",
        conf={
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
        },
        application_args=[
            "--prev-wm",
            "{{ ti.xcom_pull(task_ids='resolve_watermark')['prev_watermark'] }}",
            "--wm",
            "{{ ti.xcom_pull(task_ids='resolve_watermark')['watermark'] }}",
            "--postfix",
            "{{ params.postfix or '' }}",
            "--base-path",
            "{{ params.base_path or 's3a://lakehouse-data' }}",
        ],
    )


    get_watermark >> build_mart
