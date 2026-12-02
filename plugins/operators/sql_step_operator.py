from __future__ import annotations

import logging
from typing import Any

from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

class SQLStepOperator(BaseOperator):
    FUNCTION_NAME = "raw.f_sql_step_creation"

    template_fields = (
        "p_step_name", "p_schema_name", "p_sql_text", "p_sql_file",
        "p_postfix", "p_params",
    )

    def __init__(
        self,
        *,
        postgres_conn_id: str,
        p_step_name: str,
        p_schema_name: str,
        p_write_mode: str = "create_table",     # NEW: 'create_table'|'create_view'|'insert'|'raw'
        p_sql_text: str | None = None,
        p_sql_file: str | None = None,
        p_materialized_flg: bool | None = None, # deprecated; если None — вычисляется из mode
        p_analyze_flg: bool = True,
        p_postfix: str | None = None,
        p_params: dict | None = None,
        log_notices: bool = True,
        log_rows: bool = False,
        **kwargs,
    ):
        super().__init__(**kwargs)

        if bool(p_sql_text) == bool(p_sql_file):
            raise ValueError(f"{self.__class__.__name__}: pass exactly one of p_sql_text / p_sql_file")

        valid = {"create_table", "create_view", "insert", "delete","raw"}
        if p_write_mode not in valid:
            raise ValueError(f"p_write_mode must be one of {valid}, got {p_write_mode}")

        self.postgres_conn_id = postgres_conn_id
        self.p_step_name      = p_step_name
        self.p_schema_name    = p_schema_name
        self.p_write_mode     = p_write_mode
        self.p_sql_text       = p_sql_text
        self.p_sql_file       = p_sql_file
        self.p_materialized_flg = (p_materialized_flg
                                   if p_materialized_flg is not None
                                   else p_write_mode == "create_table")
        self.p_analyze_flg    = p_analyze_flg
        self.p_postfix        = p_postfix
        self.p_params         = p_params or {}
        self.log_notices      = log_notices
        self.log_rows         = log_rows

    def _resolve_sql(self) -> str:
        if self.p_sql_text is not None:
            return self.p_sql_text
        assert self.p_sql_file is not None
        with open(self.p_sql_file, encoding="utf-8") as f:
            return f.read()

    def execute(self, context):
        from psycopg2.extras import Json
        sql_text = self._resolve_sql()

        sql = f"""
            SELECT {self.FUNCTION_NAME}(
                p_step_name        := %(p_step_name)s::text,
                p_schema_name      := %(p_schema_name)s::text,
                p_sql_text         := %(p_sql_text)s::text,
                p_materialized_flg := %(p_materialized_flg)s,
                p_analyze_flg      := %(p_analyze_flg)s,
                p_postfix          := %(p_postfix)s::text,
                p_params           := %(p_params)s::jsonb,
                p_write_mode       := %(p_write_mode)s::text
            )
        """
        params = {
            "p_step_name":        self.p_step_name,
            "p_schema_name":      self.p_schema_name,
            "p_sql_text":         sql_text,
            "p_materialized_flg": self.p_materialized_flg,
            "p_analyze_flg":      self.p_analyze_flg,
            "p_postfix":          self.p_postfix,
            "p_params":           Json(self.p_params),
            "p_write_mode":       self.p_write_mode,
        }

        self.log.info(
            "Call %s(mode=%s, step=%s, schema=%s, source=%s)",
            self.FUNCTION_NAME, self.p_write_mode, self.p_step_name,
            self.p_schema_name,
            f"file:{self.p_sql_file}" if self.p_sql_file else "inline",
        )

        hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        conn = hook.get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                if cur.description is not None:
                    rows = cur.fetchall()
                    if self.log_rows:
                        for r in rows[:50]:
                            self.log.info("result: %s", r)
                    result = rows
                else:
                    result = cur.rowcount
                    self.log.info("rowcount=%s", result)
            conn.commit()
            return result
        except Exception:
            conn.rollback()
            raise
        finally:
            if self.log_notices:
                notices = getattr(conn, "notices", None) or []
                for n in notices:
                    self.log.info("PG NOTICE: %s", n.strip())
                if notices:
                    conn.notices.clear()
            conn.close()