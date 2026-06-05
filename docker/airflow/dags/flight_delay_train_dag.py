"""
Entrenar el modelo con Apache Airflow: DAG lanza practica-train en el cluster Spark y MLflow registra accuracy.
"""
from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("AIRFLOW_PROJECT_DIR", "/opt/project")
DOCKER_NETWORK = os.environ.get("DOCKER_NETWORK_NAME", "practica_net")
TRAIN_IMAGE = os.environ.get("TRAIN_IMAGE_NAME", "practica-train:latest")
MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")

default_args = {
    "owner": "practica",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="flight_delay_train_mlflow",
    default_args=default_args,
    description="Entrena Spark desde Iceberg/MinIO (cluster) y registra metricas en MLflow",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["train", "mlflow", "spark", "lakehouse"],
) as dag:

    check_minio = BashOperator(
        task_id="check_minio",
        bash_command="curl -sf http://minio:9000/minio/health/live",
    )

    check_mlflow = BashOperator(
        task_id="check_mlflow",
        bash_command=f"curl -sf -o /dev/null {MLFLOW_URI.rstrip('/')}/",
    )

    run_spark_train_mlflow = BashOperator(
        task_id="run_spark_train_mlflow",
        bash_command=f"""
set -euo pipefail
docker run --rm \\
  --network {DOCKER_NETWORK} \\
  --hostname train \\
  -v "{PROJECT_DIR}/models:/opt/practica/models" \\
  -e TRAIN_REQUIRE_LAKEHOUSE=true \\
  -e FORCE_RETRAIN=1 \\
  -e SPARK_CORES_MAX=2 \\
  -e SPARK_MASTER_URL=spark://spark-master:7077 \\
  -e SPARK_DRIVER_HOST=train \\
  -e SPARK_CLUSTER_WAIT_SECS=25 \\
  -e MLFLOW_TRACKING_URI={MLFLOW_URI} \\
  -e MLFLOW_EXPERIMENT_NAME=flight_delay_training \\
  -e ICEBERG_TRAINING_TABLE=lakehouse.flights.training_features \\
  -e MINIO_ENDPOINT=http://minio:9000 \\
  -e MINIO_ROOT_USER=minioadmin \\
  -e MINIO_ROOT_PASSWORD=minioadmin \\
  -e S3_WAREHOUSE_BUCKET=lakehouse \\
  -e MODEL_OUTPUT_PATH=s3a://lakehouse/models \\
  -e PRACTICA_BASE_PATH=/opt/practica \\
  {TRAIN_IMAGE}
""",
    )

    check_minio >> check_mlflow >> run_spark_train_mlflow
