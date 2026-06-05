#!/bin/bash
set -euo pipefail

MASTER="${SPARK_MASTER_URL:-spark://spark-master:7077}"
WAIT="${SPARK_CLUSTER_WAIT_SECS:-25}"
MODEL_MARKER="${FLIGHT_PREDICTOR_BASE_PATH:-/opt/practica}/models/arrival_bucketizer_2.0.bin/metadata/part-00000"
MODEL_WAIT_SECS="${SPARK_MODEL_WAIT_SECS:-7200}"

if [[ ! -f "${MODEL_MARKER}" ]]; then
  echo "Esperando modelos en ${MODEL_MARKER} (lance el DAG en Airflow si aun no existen)..."
  START=$(date +%s)
  while [[ ! -f "${MODEL_MARKER}" ]]; do
    if [[ $(($(date +%s) - START)) -gt "${MODEL_WAIT_SECS}" ]]; then
      echo "ERROR: timeout esperando modelos (${MODEL_WAIT_SECS}s)." >&2
      exit 1
    fi
    sleep 15
  done
  echo "Modelos detectados; arrancando streaming."
fi

echo "Esperando cluster Spark (${MASTER}) ${WAIT}s..."
sleep "${WAIT}"

exec "${SPARK_HOME}/bin/spark-submit" \
  --master "${MASTER}" \
  --deploy-mode client \
  --conf "spark.cores.max=${SPARK_CORES_MAX:-2}" \
  --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" \
  --conf "spark.driver.host=spark-streaming" \
  --conf "spark.driver.bindAddress=0.0.0.0" \
  --conf "spark.ui.port=4040" \
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1" \
  --class es.upm.dit.ging.predictor.MakePrediction \
  /app/flight_prediction.jar
