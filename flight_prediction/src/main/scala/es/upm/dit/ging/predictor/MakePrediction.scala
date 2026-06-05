package es.upm.dit.ging.predictor
import scala.sys.env

import org.apache.spark.ml.classification.RandomForestClassificationModel
import org.apache.spark.ml.feature.{Bucketizer, StringIndexerModel, VectorAssembler}
import org.apache.spark.sql.functions.{col, concat, from_json, lit, struct, to_json}
import org.apache.spark.sql.types.{DataTypes, StructType}
import org.apache.spark.sql.{DataFrame, SparkSession}

object MakePrediction {

  def main(args: Array[String]): Unit = {
    println("Fligth predictor starting...")

    // El master lo define spark-submit (--master spark://spark-master:7077 en Docker)
    val spark = SparkSession
      .builder
      .appName("StructuredNetworkWordCount")
      .getOrCreate()
    import spark.implicits._

    //Load the arrival delay bucketizer (FLIGHT_PREDICTOR_BASE_PATH o PROJECT_HOME)
    val base_path = env.getOrElse(
      "FLIGHT_PREDICTOR_BASE_PATH",
      env.getOrElse("PROJECT_HOME", ".")
    )
    val arrivalBucketizerPath = "%s/models/arrival_bucketizer_2.0.bin".format(base_path)
    print(arrivalBucketizerPath.toString())
    val arrivalBucketizer = Bucketizer.load(arrivalBucketizerPath)
    val columns= Seq("Carrier","Origin","Dest","Route")

    //Load all the string field vectorizer pipelines into a dict
    val stringIndexerModelPath =  columns.map(n=> ("%s/models/string_indexer_model_"
      .format(base_path)+"%s.bin".format(n)).toSeq)
    val stringIndexerModel = stringIndexerModelPath.map{n => StringIndexerModel.load(n.toString)}

    // Load the numeric vector assembler
    val vectorAssemblerPath = "%s/models/numeric_vector_assembler.bin".format(base_path)
    val vectorAssembler = VectorAssembler.load(vectorAssemblerPath)

    // Load the classifier model
    val randomForestModelPath = "%s/models/spark_random_forest_classifier.flight_delays.5.0.bin".format(
      base_path)
    val rfc = RandomForestClassificationModel.load(randomForestModelPath)

    val kafkaBootstrap = env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    val predictionTopic = env.getOrElse("KAFKA_PREDICTION_TOPIC", "flight-delay-ml-request")
    val responseTopic = env.getOrElse("KAFKA_RESPONSE_TOPIC", "flight-delay-ml-response")
    val checkpointDir = env.getOrElse("SPARK_CHECKPOINT_DIR", "/tmp/flight-predictor-checkpoint")
    val cassandraHost = env.getOrElse("SPARK_CASSANDRA_HOST", "cassandra")
    val cassandraDc = env.getOrElse("SPARK_CASSANDRA_LOCAL_DC", "datacenter1")

    spark.conf.set("spark.cassandra.connection.host", cassandraHost)
    spark.conf.set("spark.cassandra.connection.port", "9042")
    spark.conf.set("spark.cassandra.connection.localDC", cassandraDc)
    spark.conf.set("spark.cassandra.connection.ssl.enabled", "false")

    //Process Prediction Requests in Streaming
    val df = spark
      .readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", kafkaBootstrap)
      .option("subscribe", predictionTopic)
      .load()
    df.printSchema()

    val flightJsonDf = df.selectExpr("CAST(value AS STRING)")

    val flightSchema = new StructType()
      .add("Origin", DataTypes.StringType)
      .add("FlightNum", DataTypes.StringType)
      .add("DayOfWeek", DataTypes.IntegerType)
      .add("DayOfYear", DataTypes.IntegerType)
      .add("DayOfMonth", DataTypes.IntegerType)
      .add("Dest", DataTypes.StringType)
      .add("DepDelay", DataTypes.DoubleType)
      .add("Prediction", DataTypes.StringType)
      .add("Timestamp", DataTypes.TimestampType)
      .add("FlightDate", DataTypes.DateType)
      .add("Carrier", DataTypes.StringType)
      .add("UUID", DataTypes.StringType)
      .add("Distance", DataTypes.DoubleType)
      .add("Carrier_index", DataTypes.DoubleType)
      .add("Origin_index", DataTypes.DoubleType)
      .add("Dest_index", DataTypes.DoubleType)
      .add("Route_index", DataTypes.DoubleType)

    val flightNestedDf = flightJsonDf.select(from_json($"value", flightSchema).as("flight"))
    flightNestedDf.printSchema()

    // DataFrame for Vectorizing string fields with the corresponding pipeline for that column
    val flightFlattenedDf = flightNestedDf.selectExpr("flight.Origin",
      "flight.DayOfWeek","flight.DayOfYear","flight.DayOfMonth","flight.Dest",
      "flight.DepDelay","flight.Timestamp","flight.FlightDate",
      "flight.Carrier","flight.UUID","flight.Distance")
    flightFlattenedDf.printSchema()

    val predictionRequestsWithRouteMod = flightFlattenedDf.withColumn(
      "Route",
                concat(
                  flightFlattenedDf("Origin"),
                  lit('-'),
                  flightFlattenedDf("Dest")
                )
    )

    // Dataframe for Vectorizing numeric columns
    val flightFlattenedDf2 = flightNestedDf.selectExpr("flight.Origin",
      "flight.DayOfWeek","flight.DayOfYear","flight.DayOfMonth","flight.Dest",
      "flight.DepDelay","flight.Timestamp","flight.FlightDate",
      "flight.Carrier","flight.UUID","flight.Distance",
      "flight.Carrier_index","flight.Origin_index","flight.Dest_index","flight.Route_index")
    flightFlattenedDf2.printSchema()

    val predictionRequestsWithRouteMod2 = flightFlattenedDf2.withColumn(
      "Route",
      concat(
        flightFlattenedDf2("Origin"),
        lit('-'),
        flightFlattenedDf2("Dest")
      )
    )

    //Vectorize numeric columns: DepDelay, Distance and index columns
    val vectorizedFeatures = vectorAssembler.setHandleInvalid("keep").transform(predictionRequestsWithRouteMod2)

    // Inspect the vectors
    vectorizedFeatures.printSchema()

    // Drop the individual index columns
    val finalVectorizedFeatures = vectorizedFeatures
        .drop("Carrier_index")
        .drop("Origin_index")
        .drop("Dest_index")
        .drop("Route_index")

    // Inspect the finalized features
    finalVectorizedFeatures.printSchema()

    // Make the prediction
    val predictions = rfc.transform(finalVectorizedFeatures)
      .drop("Features_vec")

    // Drop the features vector and prediction metadata to give the original fields
    val finalPredictions = predictions.drop("indices").drop("values").drop("rawPrediction").drop("probability")

    // Inspect the output
    finalPredictions.printSchema()

    val checkpointBatch = "%s/predict_batch".format(checkpointDir)

    val query = finalPredictions.writeStream.foreachBatch { (batchDF: DataFrame, batchId: Long) =>
      if (!batchDF.isEmpty) {
        val skipCols = Set(
          "indices", "values", "rawPrediction", "probability", "Features_vec",
          "kafka_key", "kafka_partition", "kafka_offset", "kafka_timestamp", "kafka_timestampType"
        )
        val names = batchDF.columns.filter(c => !skipCols.contains(c))
        val jsonExpr = to_json(struct(names.map(n => col(n)): _*))
        val okRows = batchDF.filter(col("UUID").isNotNull)

        try {
          okRows
            .select(col("UUID").cast("string").alias("key"), jsonExpr.alias("value"))
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", kafkaBootstrap)
            .option("topic", responseTopic)
            .save()
        } catch {
          case e: Exception =>
            System.err.println(s"[foreachBatch $batchId] Kafka: ${e.getMessage}")
            e.printStackTrace()
        }
        try {
          okRows
            .select(col("UUID").alias("uuid"), jsonExpr.alias("payload"))
            .write
            .format("org.apache.spark.sql.cassandra")
            .option("keyspace", "flightdata")
            .option("table", "ml_prediction_by_uuid")
            .mode("append")
            .save()
        } catch {
          case e: Exception =>
            System.err.println(s"[foreachBatch $batchId] Cassandra: ${e.getMessage}")
            e.printStackTrace()
        }
      }
    }
      .option("checkpointLocation", checkpointBatch)
      .outputMode("append")
      .start()

    query.awaitTermination()
  }

}
