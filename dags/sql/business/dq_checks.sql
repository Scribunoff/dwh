DO $$
DECLARE
    v_dups_count INT;
    v_nulls_count INT;
    v_diff_count INT;
    v_schema TEXT := 'raw';
    v_table  TEXT := 'step_dlt'; 
BEGIN
    -- ==========================================
    -- 1. Проверка на дубли 
    -- ==========================================
    EXECUTE format('
        SELECT COUNT(*) FROM (
            SELECT pk, valid_from, branch_cd, deleted_flg FROM %I.%I 
            WHERE valid_to = ''2999-12-31'' 
            GROUP BY pk, valid_from, branch_cd, deleted_flg HAVING COUNT(*) > 1
        ) t', v_schema, v_table) INTO v_dups_count;

    IF v_dups_count > 0 THEN
        RAISE EXCEPTION 'DQ FAIL: Найдено % дублей по pk в таблице %.%', v_dups_count, v_schema, v_table;
    END IF;
    RAISE NOTICE 'DQ PASS: Дублей не найдено.';

    -- ==========================================
    -- 2. Проверка на NULL в критичных полях
    -- ==========================================
    EXECUTE format('
        SELECT COUNT(*) FROM %I.%I 
        WHERE valid_to = ''2999-12-31'' 
          AND (pk IS NULL OR branch_cd IS NULL OR valid_from IS NULL)', v_schema, v_table) 
    INTO v_nulls_count;

    IF v_nulls_count > 0 THEN
        RAISE EXCEPTION 'DQ FAIL: Найдено % строк с NULL в критичных полях таблицы %.%', v_nulls_count, v_schema, v_table;
    END IF;
    RAISE NOTICE 'DQ PASS: NULL в критичных полях не найдено.';


    RAISE NOTICE 'DQ PASS: успешна.';
    
END $$;