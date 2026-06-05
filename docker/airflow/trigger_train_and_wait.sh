#!/bin/bash
set -euo pipefail

DAG_ID="${AIRFLOW_TRAIN_DAG_ID:-flight_delay_train_mlflow}"
TASK_ID="${AIRFLOW_TRAIN_TASK_ID:-run_spark_train_mlflow}"
MAX_WAIT_SECS="${AIRFLOW_TRAIN_MAX_WAIT_SECS:-7200}"
POLL_SECS="${AIRFLOW_TRAIN_POLL_SECS:-20}"

echo "Esperando DAG ${DAG_ID}..."
for _ in $(seq 1 120); do
  if airflow dags list 2>/dev/null | grep -q "${DAG_ID}"; then
    break
  fi
  sleep 5
done

if ! airflow dags list 2>/dev/null | grep -q "${DAG_ID}"; then
  echo "ERROR: DAG ${DAG_ID} no encontrado." >&2
  airflow dags list-import-errors 2>&1 || true
  exit 1
fi

airflow dags unpause "${DAG_ID}" 2>/dev/null || true

RUN_ID="manual_train_$(date +%Y%m%dT%H%M%S)"
echo "Disparando ${DAG_ID} (run_id=${RUN_ID})..."
airflow dags trigger "${DAG_ID}" --run-id "${RUN_ID}"

START=$(date +%s)
while true; do
  if [ $(($(date +%s) - START)) -gt "${MAX_WAIT_SECS}" ]; then
    echo "ERROR: timeout DAG ${DAG_ID}" >&2
    exit 1
  fi
  STATE=$(airflow tasks state "${DAG_ID}" "${TASK_ID}" "${RUN_ID}" 2>/dev/null || true)
  echo "  ${TASK_ID}=${STATE:-desconocido}"
  case "${STATE}" in
    success) echo "Entrenamiento Airflow OK."; exit 0 ;;
    failed)
      airflow tasks states-for-dag-run "${DAG_ID}" "${RUN_ID}" 2>&1 || true
      exit 1 ;;
  esac
  sleep "${POLL_SECS}"
done
