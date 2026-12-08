FROM apache/airflow:2.9.3-python3.11

# 1. Устанавливаем Java (для spark-submit)
USER root
RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow

# 2. dbt в изолированном venv
RUN /usr/local/bin/python -m venv /home/airflow/dbt-venv
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

# 3. Spark в изолированном venv
RUN /usr/local/bin/python -m venv /home/airflow/spark-venv
COPY requirements-spark.txt /tmp/requirements-spark.txt
RUN /home/airflow/spark-venv/bin/pip install --no-cache-dir -r /tmp/requirements-spark.txt

# Симлинк только на spark-submit
USER root
RUN ln -sf /home/airflow/spark-venv/bin/spark-submit /usr/local/bin/spark-submit
USER airflow

ENV PYSPARK_PYTHON=/home/airflow/spark-venv/bin/python

# 4. Пакеты Airflow в основное окружение (строго через базовый pip образа!)
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
RUN /home/airflow/.local/bin/pip install --no-cache-dir -r /tmp/requirements-airflow.txt
