## dwh

# The first attempt:

make init

# Проверка, что всё ок
make check-all

# Stable flow:

make up                # поднять
make dbt-run           # прогнать dbt
make dbt-test          # тесты
make psql              # зайти в DWH
make logs-airflow      # посмотреть логи
make down              # остановить (volumes целы)

# Reinit:

make nuke              # всё снести
make init              # с нуля