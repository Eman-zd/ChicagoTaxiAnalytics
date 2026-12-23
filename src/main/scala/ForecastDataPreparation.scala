import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object ForecastDataPreparation {

  def main(args: Array[String]): Unit = {

    // Create Spark session
    val spark = SparkSession.builder()
      .appName("Forecast Data Preparation")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // Load expanded cleaned dataset
    val tripsDF = spark.read.parquet(
      "data/historical/processed/taxi_jan_apr_2024_clean"
    )

    println(s"Total Clean Trips: ${tripsDF.count()}")

    // Aggregate demand per area and sliding window
    val demandDF = tripsDF
      .groupBy(
        window(
          col("trip_start_timestamp"),
          "1 hour",
          "15 minutes"
        ),
        col("pickup_community_area")
      )
      .agg(count("*").alias("trip_count"))
      .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("pickup_community_area"),
        col("trip_count")
      )

    // Generate all complete time windows
    val windowsDF = spark.sql("""
      SELECT explode(sequence(
        TIMESTAMP '2024-01-01 00:00:00',
        TIMESTAMP '2024-04-30 23:00:00',
        INTERVAL 15 MINUTES
      )) AS window_start
    """).withColumn(
      "window_end",
      expr("window_start + INTERVAL 1 HOUR")
    )

    // Generate all community areas
    val areasDF = spark.range(1, 78)
      .select(
        col("id").cast("int")
          .alias("pickup_community_area")
      )

    // Generate all area-window combinations
    val completeGridDF = windowsDF.crossJoin(areasDF)

    // Include zero-demand windows
    val completeDemandDF = completeGridDF
      .join(
        demandDF,
        Seq(
          "window_start",
          "window_end",
          "pickup_community_area"
        ),
        "left"
      )
      .na.fill(0L, Seq("trip_count"))

    // Extract temporal forecasting features
    val featuresDF = completeDemandDF
      .withColumn(
        "day_of_week",
        dayofweek(col("window_start"))
      )
      .withColumn(
        "hour",
        hour(col("window_start"))
      )
      .withColumn(
        "minute",
        minute(col("window_start"))
      )
      .withColumn(
        "time_slot",
        (col("hour") * 4 + col("minute") / 15)
          .cast("int")
      )
      .withColumn(
        "is_weekend",
        when(
          col("day_of_week").isin(1, 7), 1
        ).otherwise(0)
      )
      .persist(StorageLevel.DISK_ONLY)

    // Verify feature records
    val totalFeatures = featuresDF.count()

    println(s"Total Feature Records: $totalFeatures")

    println(s"Zero Demand Records: ${
      featuresDF.filter(col("trip_count") === 0).count()
    }")

    // Define chronological split boundaries
    val trainEnd =
      to_timestamp(lit("2024-04-01 00:00:00"))

    val validationEnd =
      to_timestamp(lit("2024-04-16 00:00:00"))

    // Assign non-overlapping dataset splits
    val splitDF = featuresDF
      .withColumn(
        "dataset_split",
        when(
          col("window_end") <= trainEnd,
          "train"
        ).when(
          col("window_start") >= trainEnd &&
            col("window_end") <= validationEnd,
          "validation"
        ).when(
          col("window_start") >= validationEnd,
          "holdout"
        ).otherwise("excluded")
      )
      .persist(StorageLevel.DISK_ONLY)

    // Display dataset split statistics
    println("========== Dataset Splits ==========")

    splitDF
      .groupBy("dataset_split")
      .agg(
        count("*").alias("records"),
        min("window_start").alias("first_window"),
        max("window_end").alias("last_window"),
        round(avg("trip_count"), 2)
          .alias("average_demand")
      )
      .show(false)

    // Remove windows crossing split boundaries
    val finalDF = splitDF
      .filter(col("dataset_split") =!= "excluded")

    val finalCount = finalDF.count()

    println(s"Final Feature Records: $finalCount")

    println(
      s"Excluded Records: ${totalFeatures - finalCount}"
    )

    // Display sample forecasting records
    finalDF
      .orderBy("window_start", "pickup_community_area")
      .show(10, false)

    // Save reusable forecasting dataset
    val outputPath =
      "data/historical/processed/forecast_features_jan_apr_2024"

    finalDF.write
      .mode("overwrite")
      .partitionBy("dataset_split")
      .parquet(outputPath)

    featuresDF.unpersist()
    splitDF.unpersist()

    // Verify saved forecasting dataset
    val savedDF = spark.read.parquet(outputPath)
    val savedCount = savedDF.count()

    println("========== Save Verification ==========")
    println(s"Saved Records: $savedCount")
    println(s"Output Path: $outputPath")
    println(s"Save Verification: ${savedCount == finalCount}")

    spark.stop()
  }
}