CREATE OR REPLACE FUNCTION raw.f_sql_step_creation(
    p_step_name        text,
    p_schema_name      text,
    p_sql_text         text,
    p_materialized_flg bool,          -- deprecated, оставить для совместимости
    p_analyze_flg      bool,
    p_postfix          text,
    p_params           jsonb  DEFAULT '{}'::jsonb,
    p_write_mode       text   DEFAULT NULL   -- NEW: 'create_table'|'create_view'|'insert'|'raw'
)
RETURNS bool
LANGUAGE plpgsql
VOLATILE
PARALLEL UNSAFE
AS $function$
DECLARE
    v_sql_expr text;
    v_trg_name text;
    v_body     text := p_sql_text;
    v_mode     text;
    v_key      text;
    v_val      jsonb;
    v_sql_lit  text;
    v_missing  text;
    v_postfix  text;
BEGIN

    v_postfix := coalesce(p_postfix, '');
    RAISE NOTICE 'v_postfix: %', v_postfix;
    RAISE NOTICE 'p_postfix: %', p_postfix;

    IF p_postfix IS NOT NULL AND p_postfix <> '' THEN
        v_trg_name := format('%I.%I', p_schema_name, p_step_name || v_postfix);
    ELSE
        v_trg_name := format('%I.%I', p_schema_name, p_step_name);
    END IF;

    -- выбор режима
    v_mode := coalesce(
        p_write_mode,
        case when p_materialized_flg then 'create_table' else 'create_view' end
    );

    v_body := replace(v_body, '{{schema_name}}', p_schema_name);
    v_body := replace(v_body, '{{postfix}}', coalesce(v_postfix, ''));
    v_body := replace(v_body, '{postfix}', coalesce(v_postfix, ''));



    -- подстановка плейсхолдеров
    FOR v_key, v_val IN SELECT key, value FROM jsonb_each(p_params) LOOP
        IF v_val = 'null'::jsonb THEN
            v_sql_lit := 'NULL';
        ELSIF jsonb_typeof(v_val) = 'string' THEN
            v_sql_lit := quote_literal(v_val #>> '{}');
        ELSIF jsonb_typeof(v_val) IN ('number', 'boolean') THEN
            v_sql_lit := v_val::text;
        ELSE
            RAISE EXCEPTION 'param %: unsupported type %', v_key, jsonb_typeof(v_val);
        END IF;
        v_body := replace(v_body, '{{' || v_key || '}}', v_sql_lit);
    END LOOP;

    SELECT string_agg(DISTINCT m[1], ', ')
      INTO v_missing
    FROM regexp_matches(v_body, '\{\{([a-zA-Z_][a-zA-Z0-9_]*)\}\}', 'g') AS m;
    IF v_missing IS NOT NULL THEN
        RAISE EXCEPTION 'unfilled placeholders: %', v_missing;
    END IF;

    -- сборка финального SQL по режиму
    CASE v_mode
        WHEN 'create_table' THEN
            v_sql_expr := 'CREATE TABLE IF NOT EXISTS ' || v_trg_name || ' AS ' || CHR(10) || v_body;
        WHEN 'create_view' THEN
            v_sql_expr := 'CREATE VIEW '  || v_trg_name || ' AS ' || CHR(10) || v_body;
        WHEN 'insert' THEN
            -- p_sql_text — это SELECT; таргет и колонки — снаружи
            v_sql_expr := 'INSERT INTO ' || v_trg_name || ' ' || CHR(10) || v_body;
        WHEN 'delete' THEN
            v_sql_expr := 'DELETE FROM ' || v_trg_name || ' ' || CHR(10) || v_body;
        WHEN 'raw' THEN
            v_sql_expr := v_body;
        ELSE
            RAISE EXCEPTION 'unknown p_write_mode: %', v_mode;
    END CASE;

    RAISE NOTICE '[%] % started at %', v_mode, v_trg_name, clock_timestamp();
    RAISE NOTICE '%', v_sql_expr;
    EXECUTE v_sql_expr;
    RAISE NOTICE '[%] % finished at %', v_mode, v_trg_name, clock_timestamp();

    IF p_analyze_flg AND v_mode IN ('create_table', 'delete') THEN
        EXECUTE 'ANALYZE ' || v_trg_name;
    END IF;

    RETURN true;
END;
$function$;