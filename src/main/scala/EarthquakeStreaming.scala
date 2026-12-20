import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object EarthquakeStreaming {

  def main(args: Array[String]): Unit = {

    val mongoUri = "mongodb://localhost:27017"

    val spark = SparkSession.builder()
      .appName("EarthquakeWatch")
      .master("local[*]")
      .config("spark.mongodb.write.connection.uri", mongoUri)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 1. Define JSON schema
    val earthquakeSchema = new StructType()
      .add("id", StringType)
      .add("properties",
        new StructType()
          .add("mag", DoubleType)
          .add("place", StringType)
          .add("time", LongType)
      )
      .add("geometry",
        new StructType()
          .add("coordinates", ArrayType(DoubleType))
      )

    // 2. Read data from Kafka
    val kafkaDF = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "earthquake-events")
      .option("startingOffsets", "earliest")
      .load()

    // 3. Parse JSON and extract fields
    val earthquakes = kafkaDF
      .selectExpr("CAST(value AS STRING) AS json_data")
      .select(from_json(col("json_data"), earthquakeSchema).as("data"))
      .select(
        col("data.id").as("event_id"),
        col("data.properties.mag").as("magnitude"),
        col("data.properties.place").as("place"),
        col("data.properties.time").as("time"),
        col("data.geometry.coordinates").getItem(0).as("longitude"),
        col("data.geometry.coordinates").getItem(1).as("latitude"),
        col("data.geometry.coordinates").getItem(2).as("depth")
      )

    // 4. Classify regions and severity
    val classifiedEarthquakes = earthquakes
      .withColumn(
        "region_type",
        when(
          col("latitude").between(27.0, 38.0) &&
            col("longitude").between(29.0, 42.0),
          "Local"
        ).otherwise("Global")
      )
      .withColumn(
        "severity",
        when(col("magnitude").isNull, "Unknown")
          .when(col("magnitude") < 2.0, "Very Weak")
          .when(col("magnitude") < 4.0, "Weak")
          .when(col("magnitude") < 5.0, "Moderate")
          .when(col("magnitude") < 6.0, "Strong")
          .otherwise("Very Strong")
      )
      .withColumn("event_time", timestamp_millis(col("time")))
      .filter(
        col("event_id").isNotNull &&
          col("event_time").isNotNull
      )

    // 5. Deduplicate using watermark
    val deduplicatedEarthquakes = classifiedEarthquakes
      .withWatermark("event_time", "10 minutes")
      .dropDuplicates("event_id")

    // 6. Save earthquakes and alerts to MongoDB
    val eventsQuery = deduplicatedEarthquakes.writeStream
      .outputMode("append")
      .option(
        "checkpointLocation",
        "data/spark-checkpoints/earthquake-events-mongodb"
      )
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        // Save all processed earthquakes without duplicates
        batchDF.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", "EarthquakeWatch")
          .option("collection", "earthquakes")
          .option("operationType", "replace")
          .option("upsertDocument", "true")
          .option("idFieldList", "event_id")
          .save()

        // Save strong and very strong earthquakes as alerts
        val alertsDF = batchDF
          .filter(col("magnitude") >= 5.0)
          .withColumn("alert_level", col("severity"))
          .withColumn("alert_threshold", lit(5.0))

        alertsDF.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", "EarthquakeWatch")
          .option("collection", "alerts")
          .option("operationType", "replace")
          .option("upsertDocument", "true")
          .option("idFieldList", "event_id")
          .save()

        println(s"Saved events and alerts. Batch: $batchId")
      }
      .start()

    // 7. Calculate regional statistics every 5 minutes
    val regionalStatistics = deduplicatedEarthquakes
      .groupBy(
        window(col("event_time"), "5 minutes"),
        col("region_type")
      )
      .count()

    // 8. Save regional statistics to MongoDB
    val statisticsQuery = regionalStatistics.writeStream
      .outputMode("append")
      .option(
        "checkpointLocation",
        "data/spark-checkpoints/regional-statistics-mongodb"
      )
      .foreachBatch { (batchDF: DataFrame, batchId: Long) =>

        // Create a stable ID for each time window and region
        val statsWithId = batchDF.withColumn(
          "_id",
          concat_ws(
            "_",
            col("window.start").cast("string"),
            col("region_type")
          )
        )

        statsWithId.write
          .format("mongodb")
          .mode("append")
          .option("connection.uri", mongoUri)
          .option("database", "EarthquakeWatch")
          .option("collection", "regional_statistics")
          .option("operationType", "replace")
          .option("upsertDocument", "true")
          .option("idFieldList", "_id")
          .save()

        println(s"Saved regional statistics. Batch: $batchId")
      }
      .start()

    println("EarthquakeWatch Streaming Started!")

    spark.streams.awaitAnyTermination()
  }
}