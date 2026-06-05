# Airflow + Docker CLI para que el DAG ejecute practica-train en el cluster Spark.
FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends docker.io curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

COPY docker/airflow/trigger_train_and_wait.sh /opt/airflow/trigger_train_and_wait.sh
COPY docker/airflow/sync_models_from_lakehouse.sh /opt/airflow/sync_models_from_lakehouse.sh
COPY docker/airflow/entrypoint-with-train.sh /opt/airflow/entrypoint-with-train.sh
RUN chmod +x /opt/airflow/trigger_train_and_wait.sh \
    /opt/airflow/sync_models_from_lakehouse.sh \
    /opt/airflow/entrypoint-with-train.sh

# Contenedor en root (compose user: root) para docker.sock en WSL sin gosu.
