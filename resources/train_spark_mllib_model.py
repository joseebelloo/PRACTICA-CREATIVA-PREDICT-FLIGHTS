# !/usr/bin/env python

import sys, os, re
from os import environ


def _sync_lakehouse_models_to_local(spark, s3_models_uri, local_dir):
  """Copia artefactos MLlib del lakehouse (S3/MinIO) al volumen local para spark-streaming."""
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


# Pass date and base path to main() from airflow
def main(base_path):
  
  # Default to "."
  try: base_path
  except NameError: base_path = "."
  if not base_path:
    base_path = "."
  
  APP_NAME = "train_spark_mllib_model.py"

  # Lakehouse (Iceberg/MinIO) — se activa cuando ICEBERG_TRAINING_TABLE está definido
  iceberg_table   = environ.get("ICEBERG_TRAINING_TABLE", "")
  minio_endpoint  = environ.get("MINIO_ENDPOINT", "http://minio:9000").rstrip("/")
  minio_user      = environ.get("MINIO_ROOT_USER", "minioadmin")
  minio_pass      = environ.get("MINIO_ROOT_PASSWORD", "minioadmin")
  s3_bucket       = environ.get("S3_WAREHOUSE_BUCKET", "lakehouse")
  s3_model_path   = environ.get("MODEL_OUTPUT_PATH", "")

  # Docker / rúbrica punto 4: entrenamiento solo desde lakehouse y modelos en el mismo lakehouse
  require_lakehouse = environ.get("TRAIN_REQUIRE_LAKEHOUSE", "").strip().lower() in (
    "1", "true", "yes"
  )
  if require_lakehouse:
    if not iceberg_table.strip():
      sys.exit("ERROR: ICEBERG_TRAINING_TABLE obligatorio (leer datos del lakehouse, punto 4)")
    if not s3_model_path.strip().startswith("s3"):
      sys.exit("ERROR: MODEL_OUTPUT_PATH debe ser ruta s3a/s3 del lakehouse (punto 4)")

  import pyspark.sql
  from pyspark.sql.types import StringType, IntegerType, FloatType, DoubleType, DateType, TimestampType
  from pyspark.sql.types import StructType, StructField
  from pyspark.sql.functions import udf

  schema = StructType([
    StructField("ArrDelay", DoubleType(), True),     # "ArrDelay":5.0
    StructField("CRSArrTime", TimestampType(), True),    # "CRSArrTime":"2015-12-31T03:20:00.000-08:00"
    StructField("CRSDepTime", TimestampType(), True),    # "CRSDepTime":"2015-12-31T03:05:00.000-08:00"
    StructField("Carrier", StringType(), True),     # "Carrier":"WN"
    StructField("DayOfMonth", IntegerType(), True), # "DayOfMonth":31
    StructField("DayOfWeek", IntegerType(), True),  # "DayOfWeek":4
    StructField("DayOfYear", IntegerType(), True),  # "DayOfYear":365
    StructField("DepDelay", DoubleType(), True),     # "DepDelay":14.0
    StructField("Dest", StringType(), True),        # "Dest":"SAN"
    StructField("Distance", DoubleType(), True),     # "Distance":368.0
    StructField("FlightDate", DateType(), True),    # "FlightDate":"2015-12-30T16:00:00.000-08:00"
    StructField("FlightNum", StringType(), True),   # "FlightNum":"6109"
    StructField("Origin", StringType(), True),      # "Origin":"TUS"
  ])

  if iceberg_table:
    # Leer datos de entrenamiento desde la tabla Iceberg almacenada en MinIO
    catalog   = iceberg_table.split(".")[0]
    warehouse = "s3a://{}/warehouse".format(s3_bucket)
    # El master lo define spark-submit (--master spark://spark-master:7077 en Docker)
    spark = (
      pyspark.sql.SparkSession.builder
        .appName(APP_NAME)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.{}".format(catalog),
                "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.{}.type".format(catalog), "hadoop")
        .config("spark.sql.catalog.{}.warehouse".format(catalog), warehouse)
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.access.key", minio_user)
        .config("spark.hadoop.fs.s3a.secret.key", minio_pass)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    print(
      "Rúbrica punto 4 — lectura lakehouse: tabla Iceberg {} (warehouse {})".format(
        iceberg_table, warehouse
      )
    )
    features = spark.table(iceberg_table)
  else:
    # Modo local: SparkSession estándar + JSONL en disco
    try:
      sc and spark
    except (NameError, UnboundLocalError):
      import findspark
      findspark.init()
      sc = pyspark.SparkContext()
      spark = pyspark.sql.SparkSession(sc).builder.appName(APP_NAME).getOrCreate()
    input_path = "{}/data/simple_flight_delay_features.jsonl.bz2".format(base_path)
    features = spark.read.json(input_path, schema=schema)

  features.first()
  
  #
  # Check for nulls in features before using Spark ML
  #
  null_counts = [(column, features.where(features[column].isNull()).count()) for column in features.columns]
  cols_with_nulls = filter(lambda x: x[1] > 0, null_counts)
  print(list(cols_with_nulls))
  
  #
  # Add a Route variable to replace FlightNum
  #
  from pyspark.sql.functions import lit, concat
  features_with_route = features.withColumn(
    'Route',
    concat(
      features.Origin,
      lit('-'),
      features.Dest
    )
  )
  features_with_route.show(6)
  
  #
  # Use pysmark.ml.feature.Bucketizer to bucketize ArrDelay into on-time, slightly late, very late (0, 1, 2)
  #
  from pyspark.ml.feature import Bucketizer
  
  # Setup the Bucketizer
  splits = [-float("inf"), -15.0, 0, 30.0, float("inf")]
  arrival_bucketizer = Bucketizer(
    splits=splits,
    inputCol="ArrDelay",
    outputCol="ArrDelayBucket"
  )
  
  # Save the bucketizer
  # Destino principal: lakehouse (s3a) si MODEL_OUTPUT_PATH está definido; si no, carpeta local (modo libro)
  models_dir = s3_model_path if s3_model_path else "{}/models".format(base_path)
  if s3_model_path:
    print("Rúbrica punto 4 — escritura modelos en lakehouse: {}".format(models_dir))
  arrival_bucketizer_path = "{}/arrival_bucketizer_2.0.bin".format(models_dir)
  arrival_bucketizer.write().overwrite().save(arrival_bucketizer_path)
  
  # Apply the bucketizer
  ml_bucketized_features = arrival_bucketizer.transform(features_with_route)
  ml_bucketized_features.select("ArrDelay", "ArrDelayBucket").show()
  
  #
  # Extract features tools in with pyspark.ml.feature
  #
  from pyspark.ml.feature import StringIndexer, VectorAssembler
  
  # Turn category fields into indexes
  for column in ["Carrier", "Origin", "Dest", "Route"]:
    string_indexer = StringIndexer(
      inputCol=column,
      outputCol=column + "_index"
    )
    
    string_indexer_model = string_indexer.fit(ml_bucketized_features)
    ml_bucketized_features = string_indexer_model.transform(ml_bucketized_features)
    
    # Drop the original column
    ml_bucketized_features = ml_bucketized_features.drop(column)
    
    # Save the pipeline model
    string_indexer_output_path = "{}/string_indexer_model_{}.bin".format(
      models_dir,
      column
    )
    string_indexer_model.write().overwrite().save(string_indexer_output_path)
  
  # Combine continuous, numeric fields with indexes of nominal ones
  # ...into one feature vector
  numeric_columns = [
    "DepDelay", "Distance",
    "DayOfMonth", "DayOfWeek",
    "DayOfYear"]
  index_columns = ["Carrier_index", "Origin_index",
                   "Dest_index", "Route_index"]
  vector_assembler = VectorAssembler(
    inputCols=numeric_columns + index_columns,
    outputCol="Features_vec"
  )
  final_vectorized_features = vector_assembler.transform(ml_bucketized_features)
  
  # Save the numeric vector assembler
  vector_assembler_path = "{}/numeric_vector_assembler.bin".format(models_dir)
  vector_assembler.write().overwrite().save(vector_assembler_path)
  
  # Drop the index columns
  for column in index_columns:
    final_vectorized_features = final_vectorized_features.drop(column)
  
  # Inspect the finalized features
  final_vectorized_features.show()
  
  # Instantiate and fit random forest classifier on all the data
  from pyspark.ml.classification import RandomForestClassifier
  rfc = RandomForestClassifier(
    featuresCol="Features_vec",
    labelCol="ArrDelayBucket",
    predictionCol="Prediction",
    maxBins=4657,
    maxMemoryInMB=1024
  )
  model = rfc.fit(final_vectorized_features)
  
  # Save the new model over the old one
  model_output_path = "{}/spark_random_forest_classifier.flight_delays.5.0.bin".format(
    models_dir
  )
  model.write().overwrite().save(model_output_path)
  
  # Evaluate model using test data
  predictions = model.transform(final_vectorized_features)
  
  from pyspark.ml.evaluation import MulticlassClassificationEvaluator
  evaluator = MulticlassClassificationEvaluator(
    predictionCol="Prediction",
    labelCol="ArrDelayBucket",
    metricName="accuracy"
  )
  accuracy = evaluator.evaluate(predictions)
  print("Accuracy = {}".format(accuracy))

  # Copia local para spark-streaming (lectura en /opt/practica/models); el canon de rúbrica sigue en MinIO
  if s3_model_path and iceberg_table:
    local_models_dir = os.path.join(base_path, "models")
    _sync_lakehouse_models_to_local(spark, s3_model_path, local_models_dir)

  # MLflow (mejora opción A): metricas y resumen del entrenamiento
  mlflow_uri = environ.get("MLFLOW_TRACKING_URI", "").strip()
  if mlflow_uri:
    import mlflow
    local_models = os.path.join(base_path, "models")
    os.makedirs(local_models, exist_ok=True)
    summary_path = os.path.join(local_models, "mlflow_run_summary.txt")
    with open(summary_path, "w", encoding="utf-8") as fh:
      fh.write(
        "accuracy={}\niceberg_table={}\nmodels_dir={}\n".format(
          accuracy, iceberg_table or "(local)", models_dir
        )
      )
    mlflow.set_tracking_uri(mlflow_uri)
    mlflow.set_experiment(
      environ.get("MLFLOW_EXPERIMENT_NAME", "flight_delay_training")
    )
    with mlflow.start_run(run_name="spark_train"):
      mlflow.log_param("iceberg_table", iceberg_table or "")
      mlflow.log_param("models_dir", models_dir)
      mlflow.log_metric("accuracy", float(accuracy))
      mlflow.log_artifact(summary_path, artifact_path="training")
    print("MLflow: run registrado en {}".format(mlflow_uri))
  
  # Check the distribution of predictions
  predictions.groupBy("Prediction").count().show()
  
  # Check a sample
  predictions.sample(False, 0.001, 18).orderBy("CRSDepTime").show(6)

if __name__ == "__main__":
  main(sys.argv[1])
