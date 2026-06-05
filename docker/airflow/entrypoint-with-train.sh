#!/bin/bash
# Arranque sin entrenar: modelos locales o sync desde lakehouse. Re-entrenar solo con Trigger del DAG en la UI.
set -euo pipefail

if [[ -S /var/run/docker.sock ]]; then
  chmod 666 /var/run/docker.sock 2>/dev/null || true
fi

MARKER="/opt/airflow/.train_completed"
PROJECT_DIR="${AIRFLOW_PROJECT_DIR:-/opt/project}"
MODEL_MARKER="${PROJECT_DIR}/models/arrival_bucketizer_2.0.bin/metadata/part-00000"

airflow db migrate

if [[ "${_AIRFLOW_WWW_USER_CREATE:-}" == "true" ]]; then
  airflow users create \
    --username "${_AIRFLOW_WWW_USER_USERNAME:-admin}" \
    --password "${_AIRFLOW_WWW_USER_PASSWORD:-admin}" \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com 2>/dev/null || true
fi

_mark_ready() {
  touch "${MARKER}"
}

if [[ -f "${MODEL_MARKER}" ]]; then
  echo "Modelos en ${PROJECT_DIR}/models; arranque sin entrenar (use el DAG en la UI para re-entrenar)."
  _mark_ready
  exec airflow standalone
fi

# Tras compose down: MinIO conserva modelos; copiar al host sin DAG.
_lakehouse_has_models() {
  docker run --rm --network "${DOCKER_NETWORK_NAME:-practica_net}" \
    minio/mc:RELEASE.2024-10-29T15-34-59Z \
    sh -c '
      mc alias set local http://minio:9000 minioadmin minioadmin >/dev/null 2>&1 &&
      mc stat "local/lakehouse/models/arrival_bucketizer_2.0.bin/metadata/part-00000" >/dev/null 2>&1
    ' 2>/dev/null
}

if _lakehouse_has_models; then
  echo "Modelos en lakehouse (MinIO); sincronizando a ${PROJECT_DIR}/models (sin entrenar)..."
  if /opt/airflow/sync_models_from_lakehouse.sh && [[ -f "${MODEL_MARKER}" ]]; then
    _mark_ready
    echo "Sincronizacion lakehouse -> local OK."
    exec airflow standalone
  fi
  echo "AVISO: fallo la sincronizacion desde lakehouse." >&2
fi

echo "Sin modelos en disco: Airflow listo en la UI. Para entrenar, active y lance el DAG flight_delay_train_mlflow (Trigger DAG)."
echo "  http://localhost:8090 (admin/admin)"
exec airflow standalone
