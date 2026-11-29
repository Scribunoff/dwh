# 1. Подготовка
cp .env.example .env && vim .env          # выставить AIRFLOW_UID, пароли
mkdir -p dags logs plugins && chmod -R 777 logs

# 2. Сборка кастомного Airflow (с dbt, GE)
docker compose build airflow-webserver

# 3. Старт инфраструктуры (без Airflow и Superset)
docker compose up -d postgres minio minio-init
sleep 10
docker compose run --rm liquibase          # применить DDL

# 4. Проверка, что БД и бакеты созданы
docker compose exec postgres psql -U postgres -c "\l"

docker compose exec minio mc alias set local http://localhost:9000 minioadmin minioadmin
docker compose exec minio mc ls local

# 5. Инициализация Airflow (один раз)
docker compose run --rm airflow-webserver airflow db init
docker compose run --rm airflow-webserver airflow users create \
  --username admin --password admin --firstname A --lastname B \
  --role Admin --email admin@example.com

# 6. Полный старт
docker compose up -d

# 7. Проверка
open http://localhost:8080   # Airflow
open http://localhost:9001   # MinIO console
open http://localhost:8088   # Superset
