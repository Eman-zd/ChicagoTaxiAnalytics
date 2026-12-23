import com.mongodb.client.MongoClients
import com.mongodb.client.model.{Filters, Indexes}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object SaveFinalForecastResults {

  def main(args: Array[String]): Unit = {

    // 1. MongoDB configuration
    val uri = TaxiEnvironment.uri

    val dbName = TaxiEnvironment.database

    val predictionsName = "forecast_holdout_predictions"
    val metricsName = "forecast_holdout_evaluation"

    val run = "apr16_30_2024_r1"

    val versions = Seq(
      "v2",
      "recent_baseline",
      "v3",
      "v4"
    )

    // 2. Create Spark Session
    val spark = SparkSession.builder()
      .appName("Save Final Forecast Results")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      // 3. Load final holdout predictions
      println("========== Loading Predictions ==========")

      val predictions = spark.read
        .parquet("data/predictions/final_holdout")
        .withColumn("evaluation_run", lit(run))
        .withColumn(
          "_id",
          concat_ws(
            "|",
            lit(run),
            col("model_version"),
            col("pickup_community_area").cast("string"),
            col("window_start").cast("long").cast("string"),
            col("window_end").cast("long").cast("string")
          )
        )
        .persist(StorageLevel.DISK_ONLY)

      // 4. Load evaluation results
      println("========== Loading Evaluation Results ==========")

      def metric(path: String, scope: String): DataFrame = {

        spark.read
          .parquet("data/evaluation/holdout_" + path)
          .withColumn("scope", lit(scope))
      }

      val metrics = metric("overall", "overall")
        .unionByName(
          metric("demand_types", "demand_type"),
          allowMissingColumns = true
        )
        .unionByName(
          metric("high_demand_areas", "area"),
          allowMissingColumns = true
        )
        .withColumn("evaluation_run", lit(run))
        .withColumn(
          "_id",
          concat_ws(
            "|",
            lit(run),
            col("model_version"),
            col("scope"),
            coalesce(
              col("demand_type"),
              col("pickup_community_area").cast("string"),
              lit("all")
            )
          )
        )
        .cache()

      // 5. Verify prediction counts
      println("========== Input Verification ==========")

      val counts = predictions
        .groupBy("model_version")
        .count()
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toMap

      require(
        counts == versions.map(_ -> 110649L).toMap,
        s"Unexpected counts: $counts"
      )

      // 6. Check invalid predictions
      require(
        predictions.filter(
          !col("dataset_split").eqNullSafe("holdout") ||
            col("pickup_community_area").isNull ||
            col("window_start").isNull ||
            col("window_end").isNull ||
            col("actual_demand").isNull ||
            col("predicted_demand").isNull ||
            isnan(col("predicted_demand")) ||
            abs(col("predicted_demand")) === Double.PositiveInfinity ||
            col("predicted_demand") < 0
        ).isEmpty,
        "Invalid holdout rows"
      )

      // 7. Check duplicate document IDs
      require(
        predictions.select("_id").distinct().count() == 442596L,
        "Duplicate prediction keys"
      )

      // 8. Verify evaluation groups
      val expectedMetrics = for {

        version <- versions

        suffix <- Seq(
          "overall|all",
          "demand_type|zero",
          "demand_type|positive",
          "area|8",
          "area|32",
          "area|76"
        )

      } yield s"$run|$version|$suffix"

      require(
        metrics
          .select("_id")
          .collect()
          .map(_.getString(0))
          .sorted
          .sameElements(expectedMetrics.sorted),
        "Unexpected evaluation groups"
      )

      println("Input verified: 442596 predictions, 24 evaluation documents")

      // 9. Connect to MongoDB
      println("========== Connecting to MongoDB ==========")

      val client = MongoClients.create(uri)

      try {

        val db = client.getDatabase(dbName)

        // 10. Create compound indexes
        println("========== Creating Indexes ==========")

        db.getCollection(predictionsName)
          .createIndex(
            Indexes.ascending(
              "evaluation_run",
              "model_version",
              "pickup_community_area",
              "window_start"
            )
          )

        db.getCollection(metricsName)
          .createIndex(
            Indexes.ascending(
              "evaluation_run",
              "scope",
              "model_version"
            )
          )

        // 11. Save and verify MongoDB results
        def save(
                  source: DataFrame,
                  name: String,
                  expected: Long
                ): Unit = {

          val collection = db.getCollection(name)

          val selector = Filters.eq("evaluation_run", run)

          // Read existing results from MongoDB
          def readRun(): DataFrame = {

            spark.read
              .format("mongodb")
              .option("connection.uri", uri)
              .option("database", dbName)
              .option("collection", name)
              .schema(source.schema)
              .load()
              .filter(col("evaluation_run") === run)
          }

          // Check existing documents
          val before = collection.countDocuments(selector)

          require(
            before <= expected,
            s"$name has unexpected extra records"
          )

          println(
            s"$name existing: $before, missing: ${expected - before}"
          )

          // Write only missing documents
          if (before < expected) {

            val pending = if (before == 0L) {

              source

            } else {

              val previous = readRun()

              require(
                previous.exceptAll(source).isEmpty,
                s"$name contains conflicting values. Existing records were preserved."
              )

              source.join(
                previous.select("_id"),
                Seq("_id"),
                "left_anti"
              )
            }

            val batch = if (before == 0L) {
              pending
            } else {
              pending.persist(StorageLevel.DISK_ONLY)
            }

            try {

              require(
                batch.count() == expected - before,
                "Unexpected pending count"
              )

              // Write using MongoDB Spark Connector
              batch.write
                .format("mongodb")
                .option("connection.uri", uri)
                .option("database", dbName)
                .option("collection", name)
                .option("operationType", "insert")
                .option("maxBatchSize", "512")
                .mode("append")
                .save()

            } finally {

              if (before > 0L) {
                batch.unpersist()
              }
            }
          }

          // Verify saved document count
          val after = collection.countDocuments(selector)

          require(
            after == expected,
            s"$name count mismatch: $after"
          )

          // Verify saved document contents
          require(
            source.exceptAll(readRun()).isEmpty,
            s"$name read-back mismatch"
          )

          println(s"$name verified: $after")
        }

        // 12. Save predictions
        println("========== Saving Predictions ==========")

        save(
          predictions,
          predictionsName,
          442596L
        )

        // 13. Save evaluation results
        println("========== Saving Evaluation Results ==========")

        save(
          metrics,
          metricsName,
          24L
        )

        // 14. Final verification
        println("========== Final Verification ==========")

        println("MongoDB Save Verification: true")

      } finally {

        client.close()
      }

    } finally {

      spark.stop()
    }
  }
}