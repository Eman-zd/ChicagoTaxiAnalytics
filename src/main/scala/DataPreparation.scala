import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

import java.nio.file.{Files, Paths, StandardOpenOption}

object DataPreparation {

  def main(args: Array[String]): Unit = {

    // 1. Create Spark Session

    val spark = SparkSession.builder()
      .appName("Chicago Taxi Data Preparation")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      // 2. Define dataset paths

      val inputPath =
        "data/raw/taxi_trips_2024_100k.csv"

      val outputPath =
        "data/processed/taxi_trips_clean_100k"

      val jsonOutputPath =
        "data/processed/taxi_replay_100k"

      // Protect existing JSON dataset

      require(
        !Files.exists(Paths.get(jsonOutputPath)),
        "JSON dataset already exists. Use a new output path."
      )

      // 3. Define clean dataset schema

      val cleanSchema = new StructType()
        .add("trip_id", StringType)
        .add("taxi_id", StringType)
        .add("trip_start_timestamp", TimestampType)
        .add("trip_end_timestamp", TimestampType)
        .add("pickup_community_area", IntegerType)
        .add("dropoff_community_area", IntegerType)
        .add("trip_seconds", IntegerType)
        .add("trip_miles", DoubleType)

      // 4. Load existing clean dataset or prepare raw data

      val cleanDF = if (
        Files.exists(Paths.get(outputPath))
      ) {

        println("========== Existing Clean Dataset ==========")

        println("Clean CSV already exists.")
        println("Skipping data cleaning.")

        spark.read
          .schema(cleanSchema)
          .option("header", "true")
          .option("enforceSchema", "false")
          .option("mode", "FAILFAST")
          .csv(outputPath)
          .persist(StorageLevel.DISK_ONLY)

      } else {

        // 5. Read original CSV dataset

        println("========== Reading Raw Dataset ==========")

        require(
          Files.isRegularFile(Paths.get(inputPath)),
          s"Input file not found: $inputPath"
        )

        val df = spark.read
          .option("header", "true")
          .option("inferSchema", "true")
          .csv(inputPath)

        val originalRecords = df.count()

        println(s"Original records: $originalRecords")

        require(
          originalRecords == 100000,
          s"Expected 100000 records, found $originalRecords"
        )

        // 6. Select required columns

        val selectedDF = df.select(
          "trip_id",
          "taxi_id",
          "trip_start_timestamp",
          "trip_end_timestamp",
          "pickup_community_area",
          "dropoff_community_area",
          "trip_seconds",
          "trip_miles"
        )

        println(
          s"Selected columns: ${selectedDF.columns.length}"
        )

        selectedDF.printSchema()

        // 7. Remove missing values

        val nonNullDF = selectedDF.na.drop(
          Seq(
            "trip_id",
            "taxi_id",
            "trip_start_timestamp",
            "trip_end_timestamp",
            "pickup_community_area",
            "trip_seconds",
            "trip_miles"
          )
        )

        println(
          s"Records after handling missing values: ${nonNullDF.count()}"
        )

        // 8. Filter invalid values

        val validDF = nonNullDF.filter(

          col("pickup_community_area").between(1, 77) &&

            col("trip_seconds") > 0 &&

            col("trip_miles") > 0 &&

            length(trim(col("trip_id"))) > 0 &&

            length(trim(col("taxi_id"))) > 0
        )

        println(
          s"Records after filtering invalid values: ${validDF.count()}"
        )

        // 9. Remove duplicate trips

        val cleanedDF = validDF
          .dropDuplicates(Seq("trip_id"))
          .withColumn(
            "trip_start_timestamp",
            col("trip_start_timestamp").cast("timestamp")
          )
          .withColumn(
            "trip_end_timestamp",
            col("trip_end_timestamp").cast("timestamp")
          )
          .persist(StorageLevel.DISK_ONLY)

        println(
          s"Records after removing duplicates: ${cleanedDF.count()}"
        )

        // 10. Save clean CSV dataset

        cleanedDF
          .coalesce(1)
          .write
          .mode("errorifexists")
          .option("header", "true")
          .csv(outputPath)

        println(
          s"Clean dataset saved to: $outputPath"
        )

        cleanedDF
      }

      // 11. Verify clean dataset

      println("========== Clean Dataset Verification ==========")

      val totalRecords = cleanDF.count()

      require(
        totalRecords > 0,
        "Empty clean dataset"
      )

      require(
        cleanDF.filter(

          col("trip_start_timestamp").isNull ||

            col("taxi_id").isNull ||

            length(trim(col("taxi_id"))) === 0 ||

            col("trip_id").isNull ||

            length(trim(col("trip_id"))) === 0

        ).isEmpty,

        "Missing replay key or timestamp"
      )

      println(s"Total clean records: $totalRecords")

      // 12. Sort trips by original event time

      println("========== Sorting Trips ==========")

      val sortedDF = cleanDF
        .coalesce(1)
        .sortWithinPartitions(
          "trip_start_timestamp",
          "trip_id"
        )

      // 13. Save sorted JSON Lines dataset

      println("========== Saving JSON Dataset ==========")

      sortedDF.write
        .mode("errorifexists")
        .option(
          "ignoreNullFields",
          "false"
        )
        .option(
          "timestampFormat",
          "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
        )
        .option("compression", "none")
        .option("maxRecordsPerFile", "0")
        .json(jsonOutputPath)

      println(
        s"JSON dataset saved to: $jsonOutputPath"
      )

      // 14. Verify saved JSON records

      println("========== JSON Verification ==========")

      val savedRecords = spark.read
        .text(jsonOutputPath)
        .count()

      val saveVerification =
        savedRecords == totalRecords

      println(s"Clean CSV records: $totalRecords")
      println(s"Saved JSON records: $savedRecords")
      println(s"Save verification: $saveVerification")

      require(
        saveVerification,
        "JSON record count mismatch"
      )

      // 15. Save available trip count

      Files.writeString(
        Paths.get(jsonOutputPath)
          .resolve("_REPLAY_COUNT"),

        totalRecords.toString,

        StandardOpenOption.CREATE_NEW
      )

      // 16. Preview JSON messages

      println("========== JSON Preview ==========")

      spark.read
        .text(jsonOutputPath)
        .show(3, false)

      // 17. Release cached data

      cleanDF.unpersist()

      println("========== Data Preparation Completed ==========")

      println(s"Total available trips: $savedRecords")

      println("Dataset ready for Kafka replay.")

    } finally {

      spark.stop()

    }
  }
}