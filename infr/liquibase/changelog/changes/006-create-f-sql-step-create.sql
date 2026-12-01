CREATE OR REPLACE FUNCTION raw.f_sql_step_creation(
    p_step_name text,
    p_schema_name text,
    p_sql_text text,
    p_materialized_flg bool,
    p_analyze_flg bool,
    p_postfix text
)
RETURNS bool
LANGUAGE plpgsql
VOLATILE
PARALLEL UNSAFE
AS $function$
DECLARE
    v_res bool := false;
    v_sql_expr text;
    v_trg_name text;
BEGIN
    IF p_postfix IS NOT NULL AND p_postfix <> '' THEN 
        v_trg_name := format('%I.%I', p_schema_name, p_step_name || '_' || p_postfix);
    ELSE 
        v_trg_name := format('%I.%I', p_schema_name, p_step_name);
    END IF;

    IF p_materialized_flg THEN
        v_sql_expr := 'CREATE TABLE ' || v_trg_name || ' AS ' || CHR(10);
    ELSE
        v_sql_expr := 'CREATE VIEW ' || v_trg_name || ' AS ' || CHR(10);
    END IF;

    v_sql_expr := v_sql_expr || p_sql_text;
    
    RAISE NOTICE 'Creation has been started at: %', clock_timestamp();
    RAISE NOTICE '%', v_sql_expr;
    
    EXECUTE v_sql_expr;
    
    RAISE NOTICE 'Creation has been finished at: %', clock_timestamp();

    IF p_analyze_flg AND p_materialized_flg THEN 
        RAISE NOTICE 'Analyze of table % has been started at: %', v_trg_name, clock_timestamp();
        EXECUTE 'ANALYZE ' || v_trg_name;
        RAISE NOTICE 'Analyze of table % has been finished at: %', v_trg_name, clock_timestamp();
    END IF;
    
    v_res := true;
    RETURN v_res;

EXCEPTION WHEN OTHERS THEN
    RAISE WARNING 'Ошибка при выполнении SQL (%): %', SQLSTATE, SQLERRM;
    RETURN false;
END;
$function$;
