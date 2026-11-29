FROM apache/airflow:2.9.3-python3.11

# --- dbt в изолированном venv ---
RUN python -m venv /home/airflow/dbt-venv
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

# --- остальное в основное окружение ---
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN pip install --no-cache-dir -r /tmp/requirements-airflow.txt

# COPY --chown=airflow:root entrypoint.sh /entrypoint.sh
# RUN chmod +x /entrypoint.sh
# ENTRYPOINT ["/entrypoint.sh"]