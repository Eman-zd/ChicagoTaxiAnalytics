
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

object ExpandedHistoricalDataPreparation {

  def main(args: Array[String]): Unit = {

    // Create Spark session
    val spark = SparkSession.builder()
      .appName("Expanded Historical Data Preparation")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // Define explicit input schema
    val taxiSchema = StructType(Seq(
      StructField("trip_id", StringType, true),
      StructField("taxi_id", StringType, true),
      StructField("trip_start_timestamp", TimestampType, true),
      StructField("trip_end_timestamp", TimestampType, true),
      StructField("pickup_community_area", IntegerType, true),
      StructField("dropoff_community_area", IntegerType, true),
      StructField("trip_seconds", DoubleType, true),
      StructField("trip_miles", DoubleType, true)
    ))

    // Load and combine four monthly CSV files
    val rawDF = spark.read
      .option("header", "true")
      .option("enforceSchema", "false")
      .option("mode", "PERMISSIVE")
      .schema(taxiSchema)
      .csv(
        "data/historical/raw/taxi_january_2024.csv",
        "data/historical/raw/taxi_february_2024.csv",
        "data/historical/raw/taxi_march_2024.csv",
        "data/historical/raw/taxi_april_2024.csv"
      )
      .withColumn("source_file", input_file_name())
      .withColumn(
        "source_month",
        regexp_extract(
          col("source_file"),
          "taxi_([a-z]+)_2024.csv",
          1
        )
      )
      .drop("source_file")
      .persist(StorageLevel.DISK_ONLY)

    // Count original trips
    val totalTrips = rawDF.count()

    println(s"Total Original Trips: $totalTrips")

    rawDF.printSchema()

    // Count original trips per month
    val rawMonthlyDF = rawDF
      .groupBy("source_month")
      .agg(count("*").alias("original_trips"))

    println("Original Trips Per Month:")
    rawMonthlyDF.show(false)

    // Inspect missing values
    println("Missing Values:")

    rawDF.select(
      taxiSchema.fieldNames.map { c =>
        count(when(col(c).isNull, 1)).alias(c)
      }.toIndexedSeq: _*
    ).show(false)

    // Validate trip fields and timestamps
    val validDF = rawDF.filter(
      col("trip_id").isNotNull &&
        length(trim(col("trip_id"))) > 0 &&
        col("taxi_id").isNotNull &&
        length(trim(col("taxi_id"))) > 0 &&
        col("trip_start_timestamp").isNotNull &&
        col("trip_end_timestamp").isNotNull &&
        col("trip_end_timestamp") >=
          col("trip_start_timestamp") &&
        col("pickup_community_area").between(1, 77) &&
        col("trip_seconds") > 0 &&
        col("trip_miles") > 0 &&
        col("trip_start_timestamp") >=
          to_timestamp(lit("2024-01-01 00:00:00")) &&
        col("trip_start_timestamp") <
          to_timestamp(lit("2024-05-01 00:00:00"))
    ).persist(StorageLevel.DISK_ONLY)

    val validCount = validDF.count()

    // Remove duplicate trip IDs across all months
    val cleanDF = validDF
      .dropDuplicates("trip_id")
      .persist(StorageLevel.DISK_ONLY)

    val cleanCount = cleanDF.count()

    // Calculate cleaning statistics
    val invalidCount = totalTrips - validCount
    val duplicateCount = validCount - cleanCount
    val removedCount = totalTrips - cleanCount

    println("========== Cleaning Statistics ==========")

    println(s"Original Trips: $totalTrips")
    println(s"Invalid Trips: $invalidCount")
    println(s"Duplicate Trips Removed: $duplicateCount")
    println(s"Total Removed Trips: $removedCount")
    println(s"Clean Trips: $cleanCount")

    println(
      f"Retention Rate: ${cleanCount * 100.0 / totalTrips}%.2f%%"
    )

    // Calculate monthly cleaning statistics
    val cleanMonthlyDF = cleanDF
      .groupBy("source_month")
      .agg(count("*").alias("clean_trips"))

    println("========== Monthly Statistics ==========")

    rawMonthlyDF
      .join(cleanMonthlyDF, Seq("source_month"), "left")
      .na.fill(0L, Seq("clean_trips"))
      .withColumn(
        "removed_trips",
        col("original_trips") - col("clean_trips")
      )
      .withColumn(
        "retention_percent",
        round(
          col("clean_trips") * 100.0 /
            col("original_trips"),
          2
        )
      )
      .show(false)

    // Verify cleaned data coverage
    println("========== Data Coverage ==========")

    cleanDF.agg(
      min("trip_start_timestamp").alias("first_trip"),
      max("trip_start_timestamp").alias("last_trip"),
      countDistinct("pickup_community_area")
        .alias("distinct_areas"),
      countDistinct("taxi_id")
        .alias("distinct_taxis")
    ).show(false)

    // Release intermediate cached datasets
    rawDF.unpersist()
    validDF.unpersist()

    // Save expanded dataset without replacing January data
    val outputPath =
      "data/historical/processed/taxi_jan_apr_2024_clean"

    cleanDF
      .drop("source_month")
      .write
      .mode("overwrite")
      .parquet(outputPath)

    cleanDF.unpersist()

    // Verify saved dataset
    val savedDF = spark.read.parquet(outputPath)
    val savedCount = savedDF.count()

    println("========== Save Verification ==========")

    println(s"Saved Trips: $savedCount")
    println(s"Output Path: $outputPath")
    println(s"Save Verification: ${savedCount == cleanCount}")

    spark.stop()
  }
}