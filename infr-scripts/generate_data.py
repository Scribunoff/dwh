#!/usr/bin/env python3
"""
scripts/generate_data.py

Генератор синтетических данных для raw.a, raw.a_fact, raw.b, raw.c, raw.d
и raw.etl_state.

Режимы:
  full         — очистить всё и загрузить базовый срез (version_id = 1)
  incremental  — добавить порцию изменений (новый version_id)
  verify       — только напечатать счётчики по таблицам

Примеры:
  python generate_data.py --mode full --n-entities 10000
  python generate_data.py --mode incremental --pct-changed 0.05
  python generate_data.py --mode verify
"""
from __future__ import annotations

import argparse
import logging
import os
import random
import sys
from datetime import datetime, timedelta

import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

SENTINEL_VALID_TO = datetime(2999, 12, 31)
MART_NAME = "dim_x"

# SQL-фрагмент «current version» = открытая версия
CURRENT = "valid_to = '2999-12-31'"


def get_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "admin"),
        dbname=os.getenv("DWH_DB", "dwh"),
    )


def next_version_id(conn) -> int:
    """Глобальный счётчик версий = max(version_id) по всем источникам + 1."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT COALESCE(GREATEST(
                (SELECT MAX(version_id) FROM raw.a),
                (SELECT MAX(version_id) FROM raw.a_fact),
                (SELECT MAX(version_id) FROM raw.b),
                (SELECT MAX(version_id) FROM raw.c),
                (SELECT MAX(version_id) FROM raw.d)
            ), 0)
        """)
        return int(cur.fetchone()[0]) + 1


# ============================================================
# FULL
# ============================================================
def gen_full(conn, n_entities: int, n_c: int = 200, n_d: int = 100,
             version_min: int = 1000, version_max: int = 10000,
             seed: int = 42):
    random.seed(seed)
    log.info(f"FULL load: n_entities={n_entities}, n_c={n_c}, n_d={n_d}, "
             f"versions in [{version_min}, {version_max}], seed={seed}")

    with conn.cursor() as cur:
        cur.execute("TRUNCATE raw.a, raw.a_fact, raw.b, raw.c, raw.d, raw.etl_state")

    base_valid_from = datetime(2020, 1, 1)

    def rv() -> int:
        return random.randint(version_min, version_max)

    # 2. Справочники C и D — у каждого своя случайная версия
    c_rows = [(f"C{i:05d}", f"c_name_{i}", base_valid_from, SENTINEL_VALID_TO, False, rv())
              for i in range(n_c)]
    d_rows = [(f"D{i:05d}", f"d_name_{i}", base_valid_from, SENTINEL_VALID_TO, False, rv())
              for i in range(n_d)]

    # 3. A + A_fact — у каждой строки своя случайная версия
    a_rows, a_fact_rows = [], []
    for i in range(n_entities):
        pk = f"PK{i:07d}"
        bk_d = d_rows[random.randrange(n_d)][0]
        has_fct = random.random() < 0.6
        bk_fct = f"FCT{i:07d}" if has_fct else None
        a_rows.append((pk, bk_fct, bk_d, f"a_rest_{i}",
                       base_valid_from, SENTINEL_VALID_TO, False, rv()))
        if has_fct:
            processed = base_valid_from + timedelta(days=random.randint(0, 365))
            a_fact_rows.append((bk_fct, f"fct_rest_{i}", processed, False, rv()))

    # 4. B — тоже со своей случайной версией (может быть меньше версии A — реалистично)
    b_rows = []
    for (pk, *_rest) in a_rows:
        if random.random() < 0.4:
            bk_c = c_rows[random.randrange(n_c)][0]
            b_valid_from = base_valid_from + timedelta(days=random.randint(1, 365))
            b_rows.append((pk, bk_c, f"b_rest_{pk}",
                           b_valid_from, SENTINEL_VALID_TO, False, rv()))

    # 5. Insert
    with conn.cursor() as cur:
        execute_values(cur, "INSERT INTO raw.c (pk, bk_rest, valid_from, valid_to, deleted_flg, version_id) VALUES %s", c_rows)
        execute_values(cur, "INSERT INTO raw.d (pk, bk_rest, valid_from, valid_to, deleted_flg, version_id) VALUES %s", d_rows)
        execute_values(cur, "INSERT INTO raw.a (pk, bk_fct, bk_d, bk_rest, valid_from, valid_to, deleted_flg, version_id) VALUES %s", a_rows)
        if a_fact_rows:
            execute_values(cur, "INSERT INTO raw.a_fact (pk, bk_rest, processed_dttm, deleted_flg, version_id) VALUES %s", a_fact_rows)
        if b_rows:
            execute_values(cur, "INSERT INTO raw.b (pk, bk_c, bk_rest, valid_from, valid_to, deleted_flg, version_id) VALUES %s", b_rows)
    conn.commit()
    log.info(f"FULL done: a={len(a_rows)}, a_fact={len(a_fact_rows)}, b={len(b_rows)}, c={len(c_rows)}, d={len(d_rows)}")

    # ВАЖНО: etl_state = 0, НЕ MAX. Март должен обработать всё с нуля.
    _refresh_sources_versions(conn)          # a, a_fact, b, c, d = MAX(...)
    _set_mart_watermark(conn, 0)             # dim_x = 0 (mart обработает всё)
    _log_etl_state(conn, "after full")
    log.info(f"etl_state: {MART_NAME}=0 (mart will process everything)")
    return None


# ============================================================
# INCREMENTAL
# ============================================================
def gen_incremental(conn, pct_changed: float = 0.05, seed: int | None = None):
    if seed is not None:
        random.seed(seed)
    v = next_version_id(conn)
    now = datetime.utcnow().replace(microsecond=0)
    log.info(f"INCREMENTAL: version_id={v}, pct_changed={pct_changed}")

    with conn.cursor() as cur:
        # Текущее состояние A
        cur.execute(f"""
            SELECT pk, bk_fct, bk_d, bk_rest, valid_from
            FROM raw.a WHERE {CURRENT}
        """)
        current_a = cur.fetchall()
        if not current_a:
            log.error("raw.a пуста — сначала запустите --mode full")
            return None

        # Текущее состояние B
        cur.execute(f"SELECT pk FROM raw.b WHERE {CURRENT}")
        current_b = {row[0] for row in cur.fetchall()}

        # Справочники C, D
        cur.execute(f"SELECT pk FROM raw.c WHERE {CURRENT}")
        c_pks = [r[0] for r in cur.fetchall()]
        cur.execute(f"SELECT pk FROM raw.d WHERE {CURRENT}")
        d_pks = [r[0] for r in cur.fetchall()]

    n_changed = max(1, int(len(current_a) * pct_changed))
    changed = random.sample(current_a, n_changed)

    a_close, b_close = [], []
    a_new, b_new, fct_new = [], [], []

    # Распределение действий (веса)
    ACTIONS = ["update_rest", "add_b", "remove_b", "update_d", "new_fact", "late_arriving"]
    WEIGHTS = [30, 15, 15, 10, 20, 10]
    eff = now

    for pk, bk_fct, bk_d, bk_rest, current_valid_from in changed:
        has_b = pk in current_b
        action = random.choices(ACTIONS, weights=WEIGHTS, k=1)[0]

        # Валидация: если действие невозможно — fallback
        if action == "add_b" and (has_b or not c_pks):
            action = "update_rest"
        elif action == "remove_b" and not has_b:
            action = "update_rest"
        elif action == "new_fact" and bk_fct is not None:
            action = "update_rest"
        elif action == "update_d" and not d_pks:
            action = "update_rest"

        if action == "add_b":
            # branch_a -> branch_b (у pk появился активный B)
            b_new.append((pk, random.choice(c_pks), f"b_rest_{pk}",
                          eff, SENTINEL_VALID_TO, False, v))

        elif action == "remove_b":
            # branch_b -> branch_a (B логически удалён)
            b_close.append((pk, eff))
            b_new.append((pk, None, f"b_rest_{pk}_deleted",
                          eff, SENTINEL_VALID_TO, True, v))

        elif action == "update_d":
            a_close.append((pk, eff))
            a_new.append((pk, bk_fct, random.choice(d_pks),
                          f"a_rest_{pk}_v{v}", eff, SENTINEL_VALID_TO, False, v))

        elif action == "new_fact":
            new_fct = f"FCT{v:010d}_{pk[-4:]}"
            fct_new.append((new_fct, f"fct_rest_{pk}", now, False, v))
            a_close.append((pk, eff))
            a_new.append((pk, new_fct, bk_d, bk_rest,
                          eff, SENTINEL_VALID_TO, False, v))

        elif action == "late_arriving":
            late_from = now - timedelta(days=random.randint(1, 7))
            if late_from <= current_valid_from:
                # некуда «вставлять в прошлое» — делаем обычный update
                a_close.append((pk, eff))
                a_new.append((pk, bk_fct, bk_d, f"a_rest_{pk}_v{v}",
                              eff, SENTINEL_VALID_TO, False, v))
            else:
                a_close.append((pk, late_from))
                a_new.append((pk, bk_fct, bk_d, f"a_rest_late_{pk}",
                              late_from, SENTINEL_VALID_TO, False, v))

        else:  # update_rest
            a_close.append((pk, eff))
            a_new.append((pk, bk_fct, bk_d, f"a_rest_{pk}_v{v}",
                          eff, SENTINEL_VALID_TO, False, v))

    # Применяем транзакционно
    with conn.cursor() as cur:
        for pk, vt in a_close:
            cur.execute(f"UPDATE raw.a SET valid_to = %s WHERE pk = %s AND {CURRENT}", (vt, pk))
        if a_new:
            execute_values(cur,
                "INSERT INTO raw.a (pk, bk_fct, bk_d, bk_rest, valid_from, valid_to, deleted_flg, version_id) VALUES %s",
                a_new)

        for pk, vt in b_close:
            cur.execute(f"UPDATE raw.b SET valid_to = %s WHERE pk = %s AND {CURRENT}", (vt, pk))
        if b_new:
            execute_values(cur,
                "INSERT INTO raw.b (pk, bk_c, bk_rest, valid_from, valid_to, deleted_flg, version_id) VALUES %s",
                b_new)

        if fct_new:
            execute_values(cur,
                "INSERT INTO raw.a_fact (pk, bk_rest, processed_dttm, deleted_flg, version_id) VALUES %s",
                fct_new)
    conn.commit()

    log.info(
        f"INCREMENTAL done (v={v}): a_new={len(a_new)}, b_new={len(b_new)}, "
        f"fct_new={len(fct_new)}, a_closed={len(a_close)}, b_closed={len(b_close)}"
    )

    _refresh_sources_versions(conn)          # обновить maxes
    # dim_x НЕ трогаем — watermark продвинет март
    log.info(f"etl_state: sources refreshed, {MART_NAME} unchanged (mart will advance it)")

    return v


# ============================================================
# ETL STATE + VERIFY
# ============================================================
SOURCES = ("a", "a_fact", "b", "c", "d")


def _refresh_sources_versions(conn):
    """Обновить version_id у всех источников = MAX(version_id) из источника.
    dim_x (watermark мартa) НЕ трогаем — это работа мартa."""
    with conn.cursor() as cur:
        for src in SOURCES:
            cur.execute(f"""
                INSERT INTO raw.etl_state (mart_name, version_id, updated_at)
                VALUES (%s, COALESCE((SELECT MAX(version_id) FROM raw.{src}), 0), NOW())
                ON CONFLICT (mart_name) DO UPDATE
                  SET version_id = EXCLUDED.version_id,
                      updated_at = NOW()
            """, (src,))
    conn.commit()
    _log_etl_state(conn, "after sources refresh")


def _set_mart_watermark(conn, version_id: int):
    """Установить watermark мартa (dim_x)."""
    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO raw.etl_state (mart_name, version_id, updated_at)
            VALUES (%s, %s, NOW())
            ON CONFLICT (mart_name) DO UPDATE
              SET version_id = EXCLUDED.version_id,
                  updated_at = NOW()
        """, (MART_NAME, version_id))
    conn.commit()


def _log_etl_state(conn, prefix: str = ""):
    with conn.cursor() as cur:
        cur.execute("SELECT mart_name, version_id FROM raw.etl_state ORDER BY mart_name")
        for name, ver in cur.fetchall():
            log.info(f"etl_state {prefix}: {name:8s} -> {ver}")


def verify(conn):
    with conn.cursor() as cur:
        for tbl in ["a", "a_fact", "b", "c", "d"]:
            cur.execute(f"SELECT COUNT(*), MIN(version_id), MAX(version_id) FROM raw.{tbl}")
            cnt, vmin, vmax = cur.fetchone()
            log.info(f"raw.{tbl}: rows={cnt}, version range=[{vmin}, {vmax}]")
        cur.execute(f"SELECT COUNT(*) FROM raw.a WHERE {CURRENT}")
        log.info(f"raw.a (current): {cur.fetchone()[0]}")
        cur.execute(f"SELECT COUNT(*) FROM raw.b WHERE {CURRENT} AND deleted_flg = false")
        log.info(f"raw.b (current, active): {cur.fetchone()[0]}")
        cur.execute("SELECT mart_name, version_id FROM raw.etl_state ORDER BY mart_name")
        rows = cur.fetchall()
        if not rows:
            log.info("etl_state: EMPTY")
        else:
            for name, ver in rows:
                log.info(f"  {name:8s} -> {ver}")
            # stable_version_id для мартa = MIN по «движущимся» источникам
            cur.execute("""
                SELECT MIN(version_id) FROM raw.etl_state
                WHERE mart_name IN ('a', 'a_fact', 'b')
            """)
            stable = cur.fetchone()[0]
            log.info(f"  -> stable_version_id (MIN a/af/b) = {stable}")


# ============================================================
# MAIN
# ============================================================
def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["full", "incremental", "verify"], default="full")
    p.add_argument("--n-entities", type=int, default=10000)
    p.add_argument("--n-c", type=int, default=200)
    p.add_argument("--n-d", type=int, default=100)
    p.add_argument("--pct-changed", type=float, default=0.05)
    p.add_argument("--seed", type=int, default=None)
    args = p.parse_args()

    conn = get_conn()
    try:
        if args.mode == "full":
            seed = args.seed if args.seed is not None else 42
            gen_full(conn, args.n_entities, n_c=args.n_c, n_d=args.n_d, seed=seed)
        elif args.mode == "incremental":
            if gen_incremental(conn, args.pct_changed, args.seed) is None:
                sys.exit(1)
        else:
            verify(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()