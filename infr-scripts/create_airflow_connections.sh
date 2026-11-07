
#!/bin/bash
set -e

# Удаляем (если есть), игнорируя ошибку «not found»
airflow connections delete postgres_dwh 2>/dev/null || true
airflow connections add postgres_dwh \
  --conn-uri "postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@postgres:5432/${DWH_DB}"

airflow connections delete minio_s3 2>/dev/null || true
airflow connections add minio_s3 \
  --conn-type aws \
  --conn-login "${MINIO_ROOT_USER}" \
  --conn-password "${MINIO_ROOT_PASSWORD}" \
  --conn-extra "{\"endpoint_url\": \"http://minio:9000\"}"

