from __future__ import annotations

import logging
from typing import Any

from airflow.models import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)


class SQLStepOperator(BaseOperator):
    FUNCTION_NAME = "raw.f_sql_step_creation"

    template_fields = ("p_step_name", "p_schema_name", "p_sql_text", "p_materialized_flg", "p_analyze_flg", "p_postfix")

    def __init__(
        self,
        *,
        postgres_conn_id: str,
        p_step_name: str,
        p_schema_name: str,
        p_sql_text: str, 
        p_materialized_flg: bool,
        p_analyze_flg: bool,
        p_postfix: str | None,     
        log_notices: bool = True,       # логировать RAISE NOTICE из функции
        log_rows: bool = False,          # логировать RETURN-строки
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.postgres_conn_id = postgres_conn_id
        self.p_step_name = p_step_name
        self.p_schema_name = p_schema_name
        self.p_sql_text = p_sql_text
        self.p_materialized_flg = p_materialized_flg
        self.p_analyze_flg = p_analyze_flg
        self.p_postfix = p_postfix
        self.log_notices = log_notices
        self.log_rows = log_rows

    def execute(self, context):
        # Named binding через psycopg2 %(name)s — защита от инъекций и корректные типы.
        # FUNCTION_NAME — из класса, не из параметров → нельзя подменить из DAG/XCom.
        sql = f"""
            SELECT {self.FUNCTION_NAME}(
                p_step_name            := %(p_step_name)s,
                p_schema_name          := %(p_schema_name)s,
                p_sql_text             := %(p_sql_text)s,
                p_materialized_flg     := %(p_materialized_flg)s,
                p_analyze_flg          := %(p_analyze_flg)s,
                p_postfix              := %(p_postfix)s
            )
        """
        params = {
            "p_step_name": self.p_step_name,
            "p_schema_name": self.p_schema_name,
            "p_sql_text": self.p_sql_text,
            "p_materialized_flg": self.p_materialized_flg,
            "p_analyze_flg": self.p_analyze_flg,
            "p_postfix": self.p_postfix,
        }

        self.log.info("Call %s(%s,%s,%s,%s,%s,%s);",
                      self.FUNCTION_NAME, self.p_step_name, self.p_schema_name, self.p_sql_text, self.p_materialized_flg, self.p_analyze_flg, self.p_postfix)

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

                return result
        finally:
            conn.commit()
            if self.log_notices:
                notices = getattr(conn, "notices", None) or []
                for n in notices:
                    self.log.info("PG NOTICE: %s", n.strip())
                if notices:
                    conn.notices.clear()
            conn.close()