#!/bin/bash
# Copia modelos del lakehouse (MinIO) al volumen local; mucho mas rapido que re-entrenar.
set -euo pipefail

PROJECT_DIR="${AIRFLOW_PROJECT_DIR:-/opt/project}"
NETWORK="${DOCKER_NETWORK_NAME:-practica_net}"
IMAGE="${TRAIN_IMAGE_NAME:-practica-train:latest}"

docker run --rm \
  --network "${NETWORK}" \
  -v "${PROJECT_DIR}/models:/opt/practica/models" \
  -e SYNC_FROM_LAKEHOUSE_ONLY=1 \
  -e PRACTICA_BASE_PATH=/opt/practica \
  -e MINIO_ENDPOINT=http://minio:9000 \
  -e MINIO_ROOT_USER=minioadmin \
  -e MINIO_ROOT_PASSWORD=minioadmin \
  -e S3_WAREHOUSE_BUCKET=lakehouse \
  -e MODEL_OUTPUT_PATH=s3a://lakehouse/models \
  "${IMAGE}"
