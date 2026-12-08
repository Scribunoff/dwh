import os
import sys

# Добавляем корень spark-scripts в PYTHONPATH, чтобы импортировать common
sys.path.append("/opt/airflow/spark-scripts")

from pyspark.sql import functions as F
from common.spark_session import get_spark_session


def main():
    spark = get_spark_session("Init_Lakehouse_Raw_Tables")

    pg_user = os.getenv("POSTGRES_USER", "admin")
    pg_pass = os.getenv("POSTGRES_PASSWORD", "admin")
    jdbc_url = "jdbc:postgresql://postgres:5432/dwh"


    jdbc_props = {
        "user": pg_user,
        "password": pg_pass,
        "driver": "org.postgresql.Driver",
    }

    tables = ["a", "b", "c", "d", "a_fact", "etl_state"]
    base_s3_path = "s3a://lakehouse-data/raw"

    for table in tables:
        print(f"--> Reading raw.{table} from PostgreSQL...")
        df = spark.read.jdbc(url=jdbc_url, table=f"raw.{table}", properties=jdbc_props)

        # Для etl_state сбрасываем версию витрины dim_mart в 0 для чистого старта в Lakehouse
        if table == "etl_state":
            df = df.withColumn(
                "version_id",
                F.when(F.col("mart_name").like("dim_mart%"), F.lit(0)).otherwise(F.col("version_id")),
            )

        target_path = f"{base_s3_path}/{table}"
        print(f"--> Writing {table} to Delta: {target_path} (rows: {df.count()})")
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)

    print("Lakehouse raw layer initialized successfully!")
    spark.stop()


if __name__ == "__main__":
    main()
