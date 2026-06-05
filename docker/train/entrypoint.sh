#!/bin/bash
set -euo pipefail

MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"
WAIT="${SPARK_CLUSTER_WAIT_SECS:-25}"
DRIVER_HOST="${SPARK_DRIVER_HOST:-train}"

ICEBERG_VER="${ICEBERG_RUNTIME_VERSION:-1.5.2}"
HADOOP_AWS_VER="${HADOOP_AWS_VERSION:-3.3.4}"
AWS_BUNDLE_VER="${AWS_JAVA_BUNDLE_VERSION:-1.12.367}"

PACKAGES="org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:${ICEBERG_VER},org.apache.hadoop:hadoop-aws:${HADOOP_AWS_VER},com.amazonaws:aws-java-sdk-bundle:${AWS_BUNDLE_VER}"

BASE="${PRACTICA_BASE_PATH:-/opt/practica}"
MODEL_MARKER="${BASE}/models/arrival_bucketizer_2.0.bin/metadata/part-00000"

if [[ "${SYNC_FROM_LAKEHOUSE_ONLY:-}" == "1" ]]; then
  echo "Sincronizando modelos desde lakehouse (sin re-entrenar)..."
  ICEBERG_VER="${ICEBERG_RUNTIME_VERSION:-1.5.2}"
  HADOOP_AWS_VER="${HADOOP_AWS_VERSION:-3.3.4}"
  AWS_BUNDLE_VER="${AWS_JAVA_BUNDLE_VERSION:-1.12.367}"
  PACKAGES="org.apache.hadoop:hadoop-aws:${HADOOP_AWS_VER},com.amazonaws:aws-java-sdk-bundle:${AWS_BUNDLE_VER}"
  exec "${SPARK_HOME}/bin/spark-submit" \
    --master "local[*]" \
    --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" \
    --packages "${PACKAGES}" \
    /app/sync_lakehouse_models.py "${BASE}"
fi

# El DAG de Airflow pasa FORCE_RETRAIN=1 para re-entrenar sin borrar ./models en el host.
if [[ -f "${MODEL_MARKER}" && "${FORCE_RETRAIN:-}" != "1" ]]; then
  echo "Modelos ya en ${BASE}/models; omitiendo re-entrenamiento (use FORCE_RETRAIN=1 o el DAG de Airflow)."
  exit 0
fi

if [[ "${FORCE_RETRAIN:-}" == "1" ]]; then
  echo "FORCE_RETRAIN=1: re-entrenando y sobrescribiendo modelos (lakehouse + local)."
fi

echo "Esperando cluster Spark (${MASTER}) ${WAIT}s..."
sleep "${WAIT}"

exec "${SPARK_HOME}/bin/spark-submit" \
  --master "${MASTER}" \
  --deploy-mode client \
  --conf "spark.cores.max=${SPARK_CORES_MAX:-2}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" \
  --conf "spark.driver.host=${DRIVER_HOST}" \
  --conf "spark.driver.bindAddress=0.0.0.0" \
  --packages "${PACKAGES}" \
  /app/train_spark_mllib_model.py "${PRACTICA_BASE_PATH:-/opt/practica}"
