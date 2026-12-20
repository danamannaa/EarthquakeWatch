import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.nio.file.Paths

object EarthquakeBatchAnalysis {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("EarthquakeBatchAnalysis")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    // 1. Read historical USGS data
    val filePath = Paths.get(
      "data",
      "historical_earthquakes_1year.jsonl"
    ).toAbsolutePath.toString

    val rawEarthquakes = spark.read.json(filePath)

    // 2. Extract earthquake information
    val earthquakes = rawEarthquakes.select(
      col("id").as("event_id"),
      col("properties.mag").as("magnitude"),
      col("properties.place").as("place"),
      col("properties.time").as("time"),
      col("geometry.coordinates").getItem(0).as("longitude"),
      col("geometry.coordinates").getItem(1).as("latitude"),
      col("geometry.coordinates").getItem(2).as("depth")
    )

    // 3. Classify regions (same logic as Streaming)
    val classifiedEarthquakes = earthquakes
      .withColumn(
        "region_type",
        when(
          col("latitude").between(27.0, 38.0) &&
            col("longitude").between(29.0, 42.0),
          "Local"
        ).otherwise("Global")
      )

      // 4. Classify earthquake severity
      .withColumn(
        "severity",
        when(col("magnitude").isNull, "Unknown")
          .when(col("magnitude") < 2.0, "Very Weak")
          .when(col("magnitude") < 4.0, "Weak")
          .when(col("magnitude") < 5.0, "Moderate")
          .when(col("magnitude") < 6.0, "Strong")
          .otherwise("Very Strong")
      )

      // 5. Convert event time
      .withColumn(
        "event_time",
        timestamp_millis(col("time"))
      )

      // 6. Remove invalid records
      .filter(
        col("event_id").isNotNull &&
          col("event_time").isNotNull
      )
      .dropDuplicates("event_id")

    // 7. Register temporary SQL table
    classifiedEarthquakes.createOrReplaceTempView("earthquakes")

    // 8. Display total records
    println("\n========== TOTAL EARTHQUAKES ==========")
    spark.sql("""
      SELECT COUNT(*) AS total_earthquakes
      FROM earthquakes
    """).show()

    // 9. Count earthquakes by region
    println("\n========== REGIONAL STATISTICS ==========")
    spark.sql("""
      SELECT region_type, COUNT(*) AS total
      FROM earthquakes
      GROUP BY region_type
      ORDER BY total DESC
    """).show()

    // 10. Magnitude statistics
    println("\n========== MAGNITUDE STATISTICS ==========")
    spark.sql("""
      SELECT
        ROUND(AVG(magnitude), 2) AS average_magnitude,
        MAX(magnitude) AS maximum_magnitude,
        MIN(magnitude) AS minimum_magnitude
      FROM earthquakes
    """).show()

    // 11. Earthquakes by severity
    println("\n========== SEVERITY STATISTICS ==========")
    spark.sql("""
      SELECT severity, COUNT(*) AS total
      FROM earthquakes
      GROUP BY severity
      ORDER BY total DESC
    """).show()

    // 12. Local earthquakes by magnitude
    println("\n========== LOCAL EARTHQUAKES ==========")
    spark.sql("""
      SELECT
        severity,
        COUNT(*) AS total
      FROM earthquakes
      WHERE region_type = 'Local'
      GROUP BY severity
      ORDER BY total DESC
    """).show()

    // 13. Strongest local earthquakes
    println("\n========== TOP 10 LOCAL EARTHQUAKES ==========")
    spark.sql("""
      SELECT
        event_id,
        magnitude,
        place,
        latitude,
        longitude,
        depth,
        event_time
      FROM earthquakes
      WHERE region_type = 'Local'
      ORDER BY magnitude DESC
      LIMIT 10
    """).show(false)

    // 14. Close Spark
    spark.stop()
  }
}
