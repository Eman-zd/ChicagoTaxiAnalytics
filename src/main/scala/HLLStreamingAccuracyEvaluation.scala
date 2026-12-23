import org.apache.spark.sql.{SparkSession, DataFrame, Column}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.scheduler._

import java.sql.Timestamp
import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable

object HLLStreamingAccuracyEvaluation {

  def main(args: Array[String]): Unit = {

    // 1. Create Spark session
    val spark = SparkSession.builder()
      .appName("HLL Streaming Accuracy and Performance")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .config("spark.sql.shuffle.partitions", "4")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      // 2. Define experiment information
      val inputPath =
        "data/processed/taxi_replay_100k"

      val runId =
        "bench_88640_rate100_r5"

      val rsd = 0.05

      val finalWatermark = Timestamp.from(
        Instant.parse("2024-01-09T18:00:00Z")
      )

      val keys = Seq(
        "pickup_community_area",
        "window_start",
        "window_end"
      )

      // 3. Define replay schema
      val tripSchema = new StructType()
        .add("trip_id", StringType)
        .add("taxi_id", StringType)
        .add("trip_start_timestamp", TimestampType)
        .add("pickup_community_area", IntegerType)

      // 4. Load original replay dataset
      println("========== Loading Real Dataset ==========")

      val tripsDF = spark.read
        .schema(tripSchema)
        .option("mode", "FAILFAST")
        .option(
          "timestampFormat",
          "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
        )
        .json(inputPath)
        .cache()

      val totalTrips = tripsDF.count()

      println(s"Total trips: $totalTrips")

      require(
        totalTrips == 88640,
        "Unexpected dataset size"
      )

      val invalidTrips = tripsDF.filter(
        col("trip_id").isNull ||
          col("taxi_id").isNull ||
          col("trip_start_timestamp").isNull ||
          col("pickup_community_area").isNull ||
          !col("pickup_community_area").between(1, 77) ||
          length(trim(col("trip_id"))) === 0 ||
          length(trim(col("taxi_id"))) === 0
      ).count()

      require(
        invalidTrips == 0,
        "Invalid trip records found"
      )

      require(
        tripsDF.select("trip_id").distinct().count() == totalTrips,
        "Duplicate trip IDs found"
      )

      // 5. Shared window aggregation
      // Both algorithms use exactly the same conditions

      def calculateDistinct(algorithm: Column): DataFrame = {

        tripsDF
          .groupBy(
            window(
              col("trip_start_timestamp"),
              "1 hour",
              "15 minutes"
            ),
            col("pickup_community_area")
          )
          .agg(
            count("*").alias("batch_trip_count"),
            algorithm.alias("distinct_taxis")
          )
          .select(
            col("pickup_community_area"),
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("batch_trip_count"),
            col("distinct_taxis")
          )
          .filter(
            col("window_end") <= lit(finalWatermark)
          )
      }


      // ==========================================
      // Experiment 1: Streaming Accuracy
      // ==========================================

      println("\n========== Streaming Accuracy ==========")

      // 6. Calculate exact distinct taxis
      val exactDF = calculateDistinct(
        countDistinct("taxi_id")
      )
        .withColumnRenamed(
          "distinct_taxis",
          "exact_distinct_taxis"
        )
        .withColumnRenamed(
          "batch_trip_count",
          "exact_trip_count"
        )
        .cache()

      val exactGroups = exactDF.count()

      println(s"Exact finalized groups: $exactGroups")

      // 7. Read actual HLL++ streaming results
      val streamingDF = spark.read
        .format("mongodb")
        .option("connection.uri", TaxiEnvironment.uri)
        .option("database", TaxiEnvironment.database)
        .option("collection", "benchmark_demand_metrics")
        .load()
        .filter(col("benchmark_run") === runId)
        .select(
          col("pickup_community_area"),
          col("window_start"),
          col("window_end"),
          col("trip_count").alias("streaming_trip_count"),
          col("estimated_distinct_taxis")
        )
        .cache()

      val streamingGroups = streamingDF.count()

      println(s"Stored streaming groups: $streamingGroups")

      require(
        streamingGroups == 33048,
        "Unexpected number of streaming groups"
      )

      require(
        streamingDF
          .select(keys.map(col): _*)
          .distinct()
          .count() == streamingGroups,
        "Duplicate streaming window keys"
      )

      // 8. Match exact and streaming results
      val joinedDF = exactDF.join(
        streamingDF,
        keys,
        "full_outer"
      ).cache()

      val missingStreaming = joinedDF
        .filter(col("streaming_trip_count").isNull)
        .count()

      val missingExact = joinedDF
        .filter(col("exact_trip_count").isNull)
        .count()

      val tripMismatch = joinedDF
        .filter(
          col("exact_trip_count").isNotNull &&
            col("streaming_trip_count").isNotNull &&
            col("exact_trip_count") =!= col("streaming_trip_count")
        )
        .count()

      println(s"Missing streaming groups: $missingStreaming")
      println(s"Missing exact groups: $missingExact")
      println(s"Trip count mismatches: $tripMismatch")

      require(
        missingStreaming == 0 &&
          missingExact == 0 &&
          tripMismatch == 0,
        "Window comparison failed"
      )

      require(
        joinedDF
          .filter(col("estimated_distinct_taxis").isNull)
          .count() == 0,
        "Missing HLL estimates"
      )

      // 9. Calculate estimation errors
      val evaluationDF = joinedDF
        .withColumn(
          "absolute_error",
          abs(
            col("estimated_distinct_taxis") -
              col("exact_distinct_taxis")
          )
        )
        .withColumn(
          "relative_error",
          col("absolute_error").cast("double") /
            col("exact_distinct_taxis") * 100.0
        )
        .cache()

      // 10. Display accuracy summary
      val summaryDF = evaluationDF.agg(

        count("*").alias("evaluated_groups"),

        round(
          avg("relative_error"), 4
        ).alias("mean_relative_error_pct"),

        round(
          max("relative_error"), 4
        ).alias("max_relative_error_pct"),

        round(
          avg("absolute_error"), 4
        ).alias("mean_absolute_error"),

        sum(
          when(
            col("absolute_error") === 0, 1
          ).otherwise(0)
        ).alias("exact_matches"),

        sum(
          when(
            col("relative_error") > 0 &&
              col("relative_error") <= 5.0,
            1
          ).otherwise(0)
        ).alias("error_0_to_5_pct"),

        sum(
          when(
            col("relative_error") > 5.0,
            1
          ).otherwise(0)
        ).alias("error_above_5_pct")

      ).withColumn(
        "exact_match_pct",
        round(
          col("exact_matches") * 100.0 /
            col("evaluated_groups"),
          4
        )
      )

      println("\n========== Accuracy Summary ==========")

      summaryDF.show(1, false)


      // ==========================================
      // Experiment 2: Batch Performance
      // ==========================================

      println("\n========== Batch Performance ==========")

      // 11. Create comparable aggregations
      def exactBatchDF: DataFrame = {

        calculateDistinct(
          countDistinct("taxi_id")
        )
      }

      def approximateBatchDF: DataFrame = {

        calculateDistinct(
          approx_count_distinct("taxi_id", rsd)
        )
      }

      // Verify batch HLL++ against streaming HLL++
      val batchEstimates = approximateBatchDF
        .withColumnRenamed(
          "distinct_taxis",
          "batch_estimated_taxis"
        )

      val hllComparison = batchEstimates.join(
        streamingDF,
        keys,
        "full_outer"
      )

      val hllMismatches = hllComparison.filter(
        col("batch_estimated_taxis").isNull ||
          col("estimated_distinct_taxis").isNull ||
          col("batch_estimated_taxis") =!=
            col("estimated_distinct_taxis")
      ).count()

      println(s"Batch vs Streaming HLL mismatches: $hllMismatches")

      // Release intermediate caches before benchmarking
      evaluationDF.unpersist(blocking = true)
      joinedDF.unpersist(blocking = true)
      exactDF.unpersist(blocking = true)
      streamingDF.unpersist(blocking = true)

      // 12. Track task memory separately for each measurement

      val peakByGroup =
        new ConcurrentHashMap[String, AtomicLong]()

      val tasksByGroup =
        new ConcurrentHashMap[String, AtomicLong]()

      val barriers =
        new ConcurrentHashMap[String, CountDownLatch]()

      val stageGroups = mutable.Map.empty[Int, String]

      val barrierJobs = mutable.Map.empty[Int, String]

      val listener = new SparkListener {

        override def onJobStart(
                                 event: SparkListenerJobStart
                               ): Unit = {

          val group = Option(event.properties)
            .flatMap(p =>
              Option(p.getProperty("spark.jobGroup.id"))
            )

          group.foreach { id =>

            if (peakByGroup.containsKey(id)) {

              event.stageInfos.foreach { stage =>

                stageGroups(stage.stageId) = id
              }
            }

            if (barriers.containsKey(id)) {

              barrierJobs(event.jobId) = id
            }
          }
        }

        override def onTaskEnd(
                                event: SparkListenerTaskEnd
                              ): Unit = {

          if (event.taskMetrics != null) {

            stageGroups.get(event.stageId).foreach { id =>

              Option(peakByGroup.get(id)).foreach { peak =>

                peak.accumulateAndGet(
                  event.taskMetrics.peakExecutionMemory,
                  (a: Long, b: Long) => math.max(a, b)
                )
              }

              Option(tasksByGroup.get(id)).foreach { tasks =>
                tasks.incrementAndGet()
              }
            }
          }
        }

        override def onJobEnd(
                               event: SparkListenerJobEnd
                             ): Unit = {

          barrierJobs.remove(event.jobId).foreach { id =>

            Option(barriers.get(id)).foreach { latch =>

              latch.countDown()
            }
          }
        }
      }

      spark.sparkContext.addSparkListener(listener)

      // 13. Measure execution time and peak task memory

      def measure(
                   df: => DataFrame,
                   measurementId: String
                 ): (Double, Double) = {

        val peak = new AtomicLong(0L)
        val taskCount = new AtomicLong(0L)

        peakByGroup.put(measurementId, peak)
        tasksByGroup.put(measurementId, taskCount)

        spark.sparkContext.setJobGroup(
          measurementId,
          measurementId
        )

        val start = System.nanoTime()

        val results = df.collect()

        val elapsedMs =
          (System.nanoTime() - start) / 1e6

        require(
          results.length == exactGroups,
          "Unexpected number of evaluated groups"
        )

        // Wait for the asynchronous Spark listener
        // using a separate synchronization job

        val barrierId = measurementId + "_barrier"

        val latch = new CountDownLatch(1)

        barriers.put(barrierId, latch)

        spark.sparkContext.setJobGroup(
          barrierId,
          "Listener synchronization"
        )

        spark.sparkContext
          .parallelize(Seq(1), 1)
          .count()

        require(
          latch.await(30, TimeUnit.SECONDS),
          "Spark listener synchronization timed out"
        )

        require(
          taskCount.get() > 0,
          "No task memory metrics collected"
        )

        val memoryMiB =
          peak.get() / (1024.0 * 1024.0)

        spark.sparkContext.clearJobGroup()

        peakByGroup.remove(measurementId)
        tasksByGroup.remove(measurementId)
        barriers.remove(barrierId)

        (elapsedMs, memoryMiB)
      }

      // 14. Warm up both algorithms
      println("Warming up Exact Counting...")

      exactBatchDF.collect()

      println("Warming up HLL++...")

      approximateBatchDF.collect()

      // 15. Repeat measurements and alternate execution order
      val runs = 3

      val timings = (1 to runs).map { run =>

        println(s"\nMeasurement run: $run")

        val result = if (run % 2 == 1) {

          val exact = measure(
            exactBatchDF,
            s"exact_$run"
          )

          val approx = measure(
            approximateBatchDF,
            s"hll_$run"
          )

          (exact, approx)

        } else {

          val approx = measure(
            approximateBatchDF,
            s"hll_$run"
          )

          val exact = measure(
            exactBatchDF,
            s"exact_$run"
          )

          (exact, approx)
        }

        println(
          f"Exact: ${result._1._1}%.2f ms"
        )

        println(
          f"HLL++: ${result._2._1}%.2f ms"
        )

        result
      }

      // 16. Calculate performance summary

      val exactAvg =
        timings.map(_._1._1).sum / runs

      val hllAvg =
        timings.map(_._2._1).sum / runs

      val exactMedian =
        timings.map(_._1._1).sorted.apply(runs / 2)

      val hllMedian =
        timings.map(_._2._1).sorted.apply(runs / 2)

      val exactPeakMemory =
        timings.map(_._1._2).max

      val hllPeakMemory =
        timings.map(_._2._2).max

      // 17. Display final results

      println("\n========== Final Performance Results ==========")

      println(s"Dataset size: $totalTrips")
      println(s"Evaluated groups: $exactGroups")
      println(s"Repeated runs: $runs")
      println(f"Configured RSD: ${rsd * 100}%.0f%%")

      println("\n--- Execution Time ---")

      println(f"Exact Average Time: $exactAvg%.2f ms")

      println(f"HLL++ Average Time: $hllAvg%.2f ms")

      println(f"Exact Median Time: $exactMedian%.2f ms")

      println(f"HLL++ Median Time: $hllMedian%.2f ms")

      println(f"Speedup: ${exactAvg / hllAvg}%.2fx")

      println("\n--- Peak Task Execution Memory ---")

      println(f"Exact Memory: $exactPeakMemory%.2f MiB")

      println(f"HLL++ Memory: $hllPeakMemory%.2f MiB")

      if (exactPeakMemory > 0) {

        val memoryReduction =
          (exactPeakMemory - hllPeakMemory) /
            exactPeakMemory * 100.0

        println(
          f"Memory Reduction: $memoryReduction%.2f%%"
        )
      }

      // 18. Release cached input and listener
      tripsDF.unpersist(blocking = true)

      spark.sparkContext.removeSparkListener(listener)

      println("\n========== HLL Evaluation Completed ==========")

    } finally {

      spark.stop()
    }
  }
}