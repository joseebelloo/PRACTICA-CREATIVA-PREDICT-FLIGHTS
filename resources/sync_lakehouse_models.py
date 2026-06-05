#!/usr/bin/env python
"""Copia modelos desde MinIO/lakehouse a ./models sin re-entrenar (arranque rapido tras compose down)."""
import os
import sys
from os import environ


def _sync(spark, s3_models_uri, local_dir):
  os.makedirs(local_dir, exist_ok=True)
  jvm = spark._jvm
  jconf = spark.sparkContext._jsc.hadoopConfiguration()
  Path = jvm.org.apache.hadoop.fs.Path
  FileSystem = jvm.org.apache.hadoop.fs.FileSystem
  URI = jvm.java.net.URI
  FileUtil = jvm.org.apache.hadoop.fs.FileUtil
  src_path = Path(s3_models_uri)
  src_fs = FileSystem.get(URI.create(s3_models_uri), jconf)
  if not src_fs.exists(src_path):
    raise RuntimeError("No hay modelos en el lakehouse: {}".format(s3_models_uri))
  local_fs = FileSystem.getLocal(jconf)
  for status in src_fs.listStatus(src_path):
    child = status.getPath()
    name = child.getName()
    dest = Path(os.path.join(local_dir, name))
    if local_fs.exists(dest):
      local_fs.delete(dest, True)
    FileUtil.copy(src_fs, child, local_fs, dest, False, False, jconf)
  print("Modelos sincronizados: {} -> {}".format(s3_models_uri, local_dir))


def main(base_path):
  import pyspark.sql

  s3_bucket = environ.get("S3_WAREHOUSE_BUCKET", "lakehouse")
  s3_model_path = environ.get("MODEL_OUTPUT_PATH", "s3a://{}/models".format(s3_bucket))
  minio_endpoint = environ.get("MINIO_ENDPOINT", "http://minio:9000")
  minio_user = environ.get("MINIO_ROOT_USER", "minioadmin")
  minio_pass = environ.get("MINIO_ROOT_PASSWORD", "minioadmin")
  local_dir = os.path.join(base_path, "models")

  spark = (
    pyspark.sql.SparkSession.builder.appName("sync_lakehouse_models")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.access.key", minio_user)
    .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config(
      "spark.hadoop.fs.s3a.aws.credentials.provider",
      "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )
    .getOrCreate()
  )
  spark.sparkContext.setLogLevel("WARN")
  _sync(spark, s3_model_path, local_dir)
  spark.stop()


if __name__ == "__main__":
  main(sys.argv[1] if len(sys.argv) > 1 else "/opt/practica")
