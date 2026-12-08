from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def run_dq_gate(df: DataFrame, max_date: str = "2999-12-31 00:00:00"):
    """Проверка актуальных интервалов на дубли и NULL перед MERGE в витрину."""
    active_df = df.filter(F.col("valid_to") == F.to_timestamp(F.lit(max_date))).cache()

    # 1. Проверка на NULL в критичных полях
    nulls_cnt = active_df.filter(
        F.col("pk").isNull() | F.col("branch_cd").isNull() | F.col("valid_from").isNull()
    ).count()
    if nulls_cnt > 0:
        active_df.unpersist()
        raise ValueError(f"DQ FAIL: Найдено {nulls_cnt} строк с NULL в критичных полях!")

    # 2. Проверка на дубли по ключу (pk, valid_from, branch_cd)
    dups_cnt = (
        active_df.groupBy("pk", "valid_from", "branch_cd")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    active_df.unpersist()
    if dups_cnt > 0:
        raise ValueError(f"DQ FAIL: Найдено {dups_cnt} дублей по ключу (pk, valid_from, branch_cd)!")

    print("DQ GATE PASS: Дублей и NULL не найдено.")
