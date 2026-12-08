from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


def get_versioned_slice(
    spark: SparkSession,
    table_path: str,
    columns: list[str],
    unique_cols: list[str] = ["pk", "valid_from"],
    left_wm: int | None = None,
    right_wm: int | None = None,
) -> DataFrame:
    """Аналог макроса get_versioned_slice из dbt: фильтрация окна версий и дедупликация."""
    df = spark.read.format("delta").load(table_path).filter(F.col("deleted_flg") == False)

    if left_wm is not None:
        df = df.filter(F.col("version_id") > left_wm)
    if right_wm is not None:
        df = df.filter(F.col("version_id") <= right_wm)

    w = Window.partitionBy(*unique_cols).orderBy(F.col("version_id").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(*columns)
    )


def update_etl_state_delta(spark: SparkSession, state_path: str, mart_name: str, wm: int):
    """Атомарный MERGE в таблицу метаданных etl_state (аналог ON CONFLICT DO UPDATE)."""
    delta_state = DeltaTable.forPath(spark, state_path)
    new_row = spark.sql(
        f"SELECT '{mart_name}' AS mart_name, CAST({wm} AS BIGINT) AS version_id, current_timestamp() AS updated_at"
    )
    (
        delta_state.alias("tgt")
        .merge(new_row.alias("src"), "tgt.mart_name = src.mart_name")
        .whenMatchedUpdate(set={"version_id": "src.version_id", "updated_at": "src.updated_at"})
        .whenNotMatchedInsertAll()
        .execute()
    )


def maintain_delta_table(spark: SparkSession, table_path: str):
    """Компакция мелких Parquet-файлов (аналог борьбы с bloat в GP)."""
    delta_tbl = DeltaTable.forPath(spark, table_path)
    delta_tbl.optimize().executeCompaction()
