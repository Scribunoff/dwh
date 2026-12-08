from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from common.delta_utils import get_versioned_slice, maintain_delta_table, update_etl_state_delta
from common.dq_checks import run_dq_gate


def run_dim_mart_pipeline(
    spark: SparkSession,
    base_path: str,
    prev_wm: int,
    wm: int,
    postfix: str = "",
    max_date: str = "2999-12-31 00:00:00",
):
    raw_path = f"{base_path}/raw"
    mart_name = f"dim_mart{postfix}"
    mart_path = f"{base_path}/marts/{mart_name}"

    # 1. Регистрируем аксессоры (срез на wm и дельта за (prev_wm, wm])
    get_versioned_slice(spark, f"{raw_path}/a", ["pk", "bk_fct", "bk_d", "bk_rest", "valid_from", "valid_to"], right_wm=wm).createOrReplaceTempView("v_snp_a")
    get_versioned_slice(spark, f"{raw_path}/b", ["pk", "bk_c", "bk_rest", "valid_from", "valid_to"], right_wm=wm).createOrReplaceTempView("v_snp_b")
    get_versioned_slice(spark, f"{raw_path}/c", ["pk", "bk_rest", "valid_from", "valid_to"], right_wm=wm).createOrReplaceTempView("v_snp_c")
    get_versioned_slice(spark, f"{raw_path}/d", ["pk", "bk_rest", "valid_from", "valid_to"], right_wm=wm).createOrReplaceTempView("v_snp_d")
    get_versioned_slice(spark, f"{raw_path}/a_fact", ["pk", "bk_rest", "processed_dttm"], unique_cols=["pk"], right_wm=wm).createOrReplaceTempView("v_snp_a_fct")

    get_versioned_slice(spark, f"{raw_path}/a", ["pk", "valid_from"], left_wm=prev_wm, right_wm=wm).createOrReplaceTempView("f_inc_a")
    get_versioned_slice(spark, f"{raw_path}/b", ["pk", "bk_c", "bk_rest", "valid_from"], left_wm=prev_wm, right_wm=wm).createOrReplaceTempView("f_inc_b")
    get_versioned_slice(spark, f"{raw_path}/c", ["pk", "valid_from"], left_wm=prev_wm, right_wm=wm).createOrReplaceTempView("f_inc_c")
    get_versioned_slice(spark, f"{raw_path}/d", ["pk", "valid_from"], left_wm=prev_wm, right_wm=wm).createOrReplaceTempView("f_inc_d")
    get_versioned_slice(spark, f"{raw_path}/a_fact", ["pk", "processed_dttm"], unique_cols=["pk"], left_wm=prev_wm, right_wm=wm).createOrReplaceTempView("f_inc_a_fct")

    # Исторический срез B до текущего окна для inc_b_snp_1
    if prev_wm > 0:
        get_versioned_slice(spark, f"{raw_path}/b", ["pk", "bk_c", "bk_rest"], right_wm=prev_wm - 1).createOrReplaceTempView("f_inc_b_hist")
    else:
        spark.sql("SELECT CAST(NULL AS STRING) pk, CAST(NULL AS STRING) bk_c, CAST(NULL AS STRING) bk_rest WHERE 1=0").createOrReplaceTempView("f_inc_b_hist")

    # 2. Блок --inc (поиск затронутых pk и min(valid_from))
    inc_res_df = spark.sql("""
        WITH inc_a AS (SELECT pk, min(valid_from) AS valid_from FROM f_inc_a GROUP BY 1),
        inc_b AS (SELECT pk, min(valid_from) AS valid_from FROM f_inc_b GROUP BY 1),
        inc_b_snp_1 AS (
            SELECT inc.pk, min(inc.valid_from) AS valid_from
            FROM f_inc_b inc
            LEFT JOIN f_inc_b_hist snp_1
                ON snp_1.pk = inc.pk AND snp_1.bk_c = inc.bk_c AND snp_1.bk_rest = inc.bk_rest
            WHERE snp_1.pk IS NULL
            GROUP BY 1
        ),
        inc_c AS (
            SELECT b.pk, min(c.valid_from) AS valid_from
            FROM (SELECT pk, min(valid_from) AS valid_from FROM f_inc_c GROUP BY 1) c
            INNER JOIN v_snp_b b ON b.bk_c = c.pk
            GROUP BY 1
        ),
        inc_a_b_c AS (
            SELECT a.pk, min(u.valid_from) AS valid_from
            FROM (
                SELECT pk, valid_from FROM inc_b
                UNION SELECT pk, valid_from FROM inc_b_snp_1
                UNION SELECT pk, valid_from FROM inc_c
            ) u
            INNER JOIN v_snp_a a ON u.pk = a.pk
            GROUP BY 1
        ),
        inc_d AS (
            SELECT a.pk, min(d.valid_from) AS valid_from
            FROM (SELECT pk, min(valid_from) AS valid_from FROM f_inc_d GROUP BY 1) d
            INNER JOIN v_snp_a a ON a.bk_d = d.pk
            GROUP BY 1
        ),
        inc_fct AS (
            SELECT a.pk, min(fct.valid_from) AS valid_from
            FROM (SELECT pk, min(processed_dttm) AS valid_from FROM f_inc_a_fct GROUP BY 1) fct
            INNER JOIN v_snp_a a ON a.bk_fct = fct.pk
            GROUP BY 1
        )
        SELECT pk, min(valid_from) AS valid_from
        FROM (
            SELECT * FROM inc_a UNION ALL SELECT * FROM inc_b UNION ALL
            SELECT * FROM inc_a_b_c UNION ALL SELECT * FROM inc_d UNION ALL SELECT * FROM inc_fct
        ) all_inc
        GROUP BY 1
    """).cache()
    inc_res_df.createOrReplaceTempView("inc_res")

    # 3. Блок --tl + --business (нарезка таймлайна и сборка веток branch_a / branch_b)
    step_final_df = spark.sql(f"""
        WITH tl_a AS (
            SELECT DISTINCT inc.pk, a.bk_fct, a.bk_d, a.valid_from, a.valid_to, inc.valid_from AS min_dt
            FROM inc_res inc
            INNER JOIN v_snp_a a ON inc.pk = a.pk AND inc.valid_from < a.valid_to
        ),
        tl_b AS (
            SELECT DISTINCT tl.pk, tl.min_dt, b.bk_c, b.valid_from, b.valid_to
            FROM tl_a tl
            INNER JOIN v_snp_b b ON tl.pk = b.pk AND tl.min_dt < b.valid_to
        ),
        tl_c AS (
            SELECT DISTINCT tl.pk, c.valid_from, c.valid_to
            FROM tl_b tl
            INNER JOIN v_snp_c c ON tl.bk_c = c.pk AND tl.min_dt < c.valid_to
        ),
        tl_fct AS (
            SELECT DISTINCT tl.pk, fct.processed_dttm AS valid_from
            FROM (SELECT pk, bk_fct, max(valid_to) AS valid_to, min(min_dt) AS min_dt FROM tl_a GROUP BY 1, 2) tl
            INNER JOIN v_snp_a_fct fct ON fct.pk = tl.bk_fct AND tl.min_dt <= fct.processed_dttm AND tl.valid_to > fct.processed_dttm
        ),
        tl_d AS (
            SELECT DISTINCT tl.pk, d.valid_from, d.valid_to
            FROM tl_a tl
            INNER JOIN v_snp_d d ON tl.bk_d = d.pk AND tl.min_dt < d.valid_to
        ),
        tl_res AS (
            SELECT
                pk,
                valid_from,
                lead(valid_from, 1, CAST('{max_date}' AS TIMESTAMP)) OVER (PARTITION BY pk ORDER BY valid_from ASC) AS valid_to
            FROM (
                SELECT DISTINCT pk, valid_from FROM tl_a UNION
                SELECT DISTINCT pk, valid_from FROM tl_b UNION
                SELECT DISTINCT pk, valid_from FROM tl_c UNION
                SELECT DISTINCT pk, valid_from FROM tl_d UNION
                SELECT DISTINCT pk, valid_from FROM tl_fct UNION
                SELECT DISTINCT pk, valid_to AS valid_from FROM tl_a WHERE valid_to <> CAST('{max_date}' AS TIMESTAMP) UNION
                SELECT DISTINCT pk, valid_to AS valid_from FROM tl_b WHERE valid_to <> CAST('{max_date}' AS TIMESTAMP) UNION
                SELECT DISTINCT pk, valid_to AS valid_from FROM tl_c WHERE valid_to <> CAST('{max_date}' AS TIMESTAMP) UNION
                SELECT DISTINCT pk, valid_to AS valid_from FROM tl_d WHERE valid_to <> CAST('{max_date}' AS TIMESTAMP)
            ) pts
        ),
        step_3 AS (
            SELECT
                tl.pk, tl.valid_from, tl.valid_to,
                A.bk_rest AS bk_a,
                A_fct.bk_rest AS fct_a,
                D.bk_rest AS bk_d
            FROM tl_res tl
            INNER JOIN v_snp_a A ON A.pk = tl.pk AND A.valid_from <= tl.valid_from AND A.valid_to > tl.valid_from
            LEFT JOIN v_snp_a_fct A_fct ON A_fct.pk = A.bk_fct AND A_fct.processed_dttm <= tl.valid_from
            LEFT JOIN v_snp_d D ON D.pk = A.bk_d AND D.valid_from <= tl.valid_from AND D.valid_to > tl.valid_from
        ),
        step_5 AS (
            SELECT
                s.pk, s.valid_from, s.valid_to, s.bk_a, s.fct_a, s.bk_d,
                B.bk_rest AS bk_b,
                C.bk_rest AS bk_c
            FROM step_3 s
            LEFT JOIN v_snp_b B ON B.pk = s.pk AND B.valid_from <= s.valid_from AND B.valid_to > s.valid_from
            LEFT JOIN v_snp_c C ON C.pk = B.bk_c AND C.valid_from <= s.valid_from AND C.valid_to > s.valid_from
        )
        SELECT pk, bk_a, fct_a, bk_b, bk_c, bk_d, 'branch_b' AS branch_cd, valid_from, valid_to, false AS deleted_flg, CAST({wm} AS BIGINT) AS version_id
        FROM step_5
        UNION ALL
        SELECT pk, bk_a, fct_a, NULL AS bk_b, NULL AS bk_c, bk_d, 'branch_a' AS branch_cd, valid_from, valid_to, false AS deleted_flg, CAST({wm} AS BIGINT) AS version_id
        FROM step_3
    """).cache()

    # 4. DQ Gate перед записью в витрину
    run_dq_gate(step_final_df, max_date=max_date)

    # 5. Запись или атомарный MERGE INTO (с мягким удалением схлопнувшихся интервалов)
    if not DeltaTable.isDeltaTable(spark, mart_path):
        print(f"--> Creating initial Delta mart at {mart_path}")
        step_final_df.write.format("delta").mode("overwrite").save(mart_path)
    else:
        print(f"--> Merging batch into Delta mart at {mart_path}")
        target_delta = DeltaTable.forPath(spark, mart_path)
        target_delta.alias("tgt").createOrReplaceTempView("tgt_mart")
        step_final_df.createOrReplaceTempView("step_final")

        # Находим записи для soft-delete только среди затронутых pk
        step_del_df = spark.sql(f"""
            SELECT
                src.pk, src.bk_a, src.fct_a, src.bk_b, src.bk_c, src.bk_d,
                src.branch_cd, src.valid_from, src.valid_to,
                true AS deleted_flg, CAST({wm} AS BIGINT) AS version_id
            FROM tgt_mart src
            INNER JOIN (SELECT DISTINCT pk FROM inc_res) aff ON src.pk = aff.pk
            LEFT JOIN step_final bl
                ON bl.pk = src.pk AND bl.valid_from = src.valid_from AND bl.branch_cd = src.branch_cd
            WHERE bl.valid_from IS NULL AND src.deleted_flg = false
        """)

        delta_to_merge = step_final_df.unionByName(step_del_df)

        (
            target_delta.alias("tgt")
            .merge(
                delta_to_merge.alias("src"),
                "tgt.pk = src.pk AND tgt.valid_from = src.valid_from AND tgt.branch_cd = src.branch_cd",
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
                )
    # 6. Обновление watermark в etl_state и компакция файлов
    update_etl_state_delta(spark, f"{raw_path}/etl_state", mart_name, wm)
    maintain_delta_table(spark, mart_path)
    step_final_df.unpersist()
    inc_res_df.unpersist()
    print(f"Pipeline finished successfully for {mart_name} (wm={wm})!")