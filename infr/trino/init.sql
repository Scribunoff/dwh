CREATE SCHEMA IF NOT EXISTS lakehouse.raw WITH (location = 's3a://lakehouse-data/raw');
CREATE SCHEMA IF NOT EXISTS lakehouse.staging WITH (location = 's3a://lakehouse-data/staging');
CREATE SCHEMA IF NOT EXISTS lakehouse.marts WITH (location = 's3a://lakehouse-data/marts');

-- Регистрируем существующие Delta-таблицы в каталоге Trino
CALL lakehouse.system.register_table(schema_name => 'raw', table_name => 'a', table_location => 's3a://lakehouse-data/raw/a');
CALL lakehouse.system.register_table(schema_name => 'raw', table_name => 'b', table_location => 's3a://lakehouse-data/raw/b');
CALL lakehouse.system.register_table(schema_name => 'raw', table_name => 'c', table_location => 's3a://lakehouse-data/raw/c');
CALL lakehouse.system.register_table(schema_name => 'raw', table_name => 'd', table_location => 's3a://lakehouse-data/raw/d');
CALL lakehouse.system.register_table(schema_name => 'raw', table_name => 'a_fact', table_location => 's3a://lakehouse-data/raw/a_fact');
CALL lakehouse.system.register_table(schema_name => 'raw', table_name => 'etl_state', table_location => 's3a://lakehouse-data/raw/etl_state');
CALL lakehouse.system.register_table(schema_name => 'marts', table_name => 'dim_mart', table_location => 's3a://lakehouse-data/marts/dim_mart');
