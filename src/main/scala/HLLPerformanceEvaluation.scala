import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.scheduler._
import java.util.concurrent.atomic.AtomicLong

object HLLPerformanceEvaluation {

  def main(args: Array[String]): Unit = {

    // ==========================================
    // 1. Create Spark Session
    // ==========================================

    val spark = SparkSession.builder()
      .appName("HLL Performance Evaluation")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "America/Chicago")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // ==========================================
    // 2. Experiment Configuration
    // ==========================================

    val mode = args.headOption.getOrElse("real-scalability")

    val validModes = Set(
      "scalability",
      "rsd",
      "all",
      "real-scalability",
      "real-rsd",
      "real-all"
    )

    val warmupRuns = 3
    val measuredRuns = 5

    val rsdValues = Seq(
      0.10,
      0.05,
      0.02,
      0.01
    )

    val inputPath =
      "data/historical/processed/taxi_jan_apr_2024_clean"

    // ==========================================
    // 3. Monitor Peak Task Execution Memory
    // ==========================================

    val peakMemory = new AtomicLong(0L)

    spark.sparkContext.addSparkListener(
      new SparkListener {

        override def onTaskEnd(
                                event: SparkListenerTaskEnd
                              ): Unit = {

          if (event.taskMetrics != null) {

            val memory =
              event.taskMetrics.peakExecutionMemory

            peakMemory.accumulateAndGet(
              memory,
              (a: Long, b: Long) => math.max(a, b)
            )
          }
        }
      }
    )

    // ==========================================
    // 4. Measure Execution Time and Memory
    // ==========================================

    def measure(
                 df: => DataFrame
               ): (Long, Double, Long) = {

      // Allow pending listener events to arrive
      Thread.sleep(500)

      peakMemory.set(0L)

      val start = System.nanoTime()

      val result = df.collect()(0).getLong(0)

      val elapsed =
        (System.nanoTime() - start) / 1e6

      // Allow task metrics to arrive
      Thread.sleep(500)

      val memory = peakMemory.get()

      (result, elapsed, memory)
    }

    // ==========================================
    // 5. Compare Exact Counting and HLL++
    // ==========================================

    def evaluate(
                  dataDF: DataFrame,
                  columnName: String,
                  datasetSize: Long,
                  rsd: Double,
                  experimentName: String
                ): Unit = {

      // Exact distinct counting
      def exactDF: DataFrame = dataDF.agg(
        countDistinct(columnName)
          .alias("distinct_count")
      )

      // Approximate distinct counting
      def approxDF: DataFrame = dataDF.agg(
        approx_count_distinct(columnName, rsd)
          .alias("distinct_count")
      )

      println("\n========================================")
      println(s"Experiment: $experimentName")
      println(s"Dataset Size: $datasetSize")
      println(f"Target RSD: ${rsd * 100}%.0f%%")
      println("========================================")

      // Warm up both methods
      println("Warming up both methods...")

      for (_ <- 1 to warmupRuns) {

        exactDF.collect()
        approxDF.collect()
      }

      // Repeat measurements and alternate order
      val timings = (1 to measuredRuns).map { run =>

        println(s"Measurement $run / $measuredRuns")

        if (run % 2 == 1) {

          val exact = measure(exactDF)
          val approx = measure(approxDF)

          (exact, approx)

        } else {

          val approx = measure(approxDF)
          val exact = measure(exactDF)

          (exact, approx)
        }
      }

      // ========================================
      // Accuracy Statistics
      // ========================================

      val exactCount = timings.head._1._1

      val estimatedCount = timings.head._2._1

      require(
        exactCount > 0,
        "No distinct values found"
      )

      require(
        timings.forall(_._1._1 == exactCount),
        "Inconsistent exact counting results"
      )

      require(
        timings.forall(_._2._1 == estimatedCount),
        "Inconsistent approximate counting results"
      )

      val absoluteError =
        math.abs(estimatedCount - exactCount)

      val relativeError =
        absoluteError.toDouble / exactCount * 100

      // ========================================
      // Execution Time Statistics
      // ========================================

      val exactTimes =
        timings.map(_._1._2)

      val approxTimes =
        timings.map(_._2._2)

      val exactAvg =
        exactTimes.sum / exactTimes.size

      val approxAvg =
        approxTimes.sum / approxTimes.size

      val exactMedian =
        exactTimes.sorted.apply(exactTimes.size / 2)

      val approxMedian =
        approxTimes.sorted.apply(approxTimes.size / 2)

      val speedup =
        exactAvg / approxAvg

      val medianSpeedup =
        exactMedian / approxMedian

      // ========================================
      // Peak Task Execution Memory
      // ========================================

      val exactMemory =
        timings.map(_._1._3).max / 1024.0

      val approxMemory =
        timings.map(_._2._3).max / 1024.0

      // ========================================
      // Display Results
      // ========================================

      println("\n========== EXPERIMENT RESULTS ==========")

      println(s"Experiment: $experimentName")
      println(s"Dataset Size: $datasetSize")
      println(f"Target RSD: ${rsd * 100}%.0f%%")

      println("\n--- Accuracy ---")

      println(s"Exact Count: $exactCount")

      println(s"Estimated Count: $estimatedCount")

      println(s"Absolute Error: $absoluteError")

      println(f"Relative Error: $relativeError%.4f%%")

      println("\n--- Execution Time ---")

      println(f"Exact Average Time: $exactAvg%.2f ms")

      println(f"HLL++ Average Time: $approxAvg%.2f ms")

      println(f"Exact Median Time: $exactMedian%.2f ms")

      println(f"HLL++ Median Time: $approxMedian%.2f ms")

      println(f"Average Speedup: $speedup%.2fx")

      println(f"Median Speedup: $medianSpeedup%.2fx")

      println("\n--- Peak Task Execution Memory ---")

      println(
        f"Exact Peak Task Memory: $exactMemory%.2f KiB"
      )

      println(
        f"HLL++ Peak Task Memory: $approxMemory%.2f KiB"
      )

      if (exactMemory > 0 && approxMemory > 0) {

        val memoryReduction =
          (exactMemory - approxMemory) /
            exactMemory * 100

        println(
          f"Memory Reduction: $memoryReduction%.2f%%"
        )

      } else {

        println("Memory Reduction: N/A")
      }

      println("========================================")
    }

    try {

      require(
        validModes.contains(mode),
        s"Invalid experiment mode: $mode"
      )

      println("\n========== HLL++ EVALUATION ==========")
      println(s"Selected Mode: $mode")
      println(s"Warm-up Runs: $warmupRuns")
      println(s"Measured Runs: $measuredRuns")

      // ========================================
      // 6. Synthetic Data Scalability
      // ========================================

      if (mode == "scalability" || mode == "all") {

        val sizes = Seq(
          10000L,
          100000L,
          1000000L
        )

        sizes.foreach { size =>

          val dataDF = spark.range(size)
            .repartition(4)
            .toDF()
            .cache()

          try {

            dataDF.count()

            evaluate(
              dataDF,
              "id",
              size,
              0.05,
              "Synthetic Scalability"
            )

          } finally {

            dataDF.unpersist(blocking = true)
          }
        }
      }

      // ========================================
      // 7. Synthetic Data RSD Comparison
      // ========================================

      if (mode == "rsd" || mode == "all") {

        val fixedSize = 1000000L

        val dataDF = spark.range(fixedSize)
          .repartition(4)
          .toDF()
          .cache()

        try {

          dataDF.count()

          rsdValues.foreach { rsd =>

            evaluate(
              dataDF,
              "id",
              fixedSize,
              rsd,
              "Synthetic RSD Comparison"
            )
          }

        } finally {

          dataDF.unpersist(blocking = true)
        }
      }

      // ========================================
      // 8. Load Real Historical Taxi Data
      // ========================================

      if (
        mode == "real-scalability" ||
          mode == "real-rsd" ||
          mode == "real-all"
      ) {

        println("\n========== REAL TAXI DATA ==========")

        val historicalDF = spark.read
          .parquet(inputPath)
          .select(
            "trip_id",
            "taxi_id"
          )

        historicalDF.printSchema()

        // Validate the input dataset
        val totalTrips = historicalDF.count()

        require(
          totalTrips > 0,
          "Historical dataset is empty"
        )

        val invalidTrips = historicalDF.filter(
          col("trip_id").isNull ||
            length(trim(col("trip_id"))) === 0 ||
            col("taxi_id").isNull ||
            length(trim(col("taxi_id"))) === 0
        ).count()

        require(
          invalidTrips == 0,
          "Invalid trip IDs or taxi IDs found"
        )

        println(s"Total Clean Trips: $totalTrips")
        println(s"Invalid Trips: $invalidTrips")

        // Prepare deterministic nested samples
        def prepareSample(size: Long): DataFrame = {

          require(
            size > 0 && size <= totalTrips,
            "Invalid sample size"
          )

          historicalDF
            .orderBy(
              xxhash64(col("trip_id")),
              col("trip_id")
            )
            .limit(size.toInt)
            .select("taxi_id")
            .repartition(4)
            .cache()
        }

        // ======================================
        // 9. Real Data Scalability
        // ======================================

        if (
          mode == "real-scalability" ||
            mode == "real-all"
        ) {

          println(
            "\n========== REAL DATA SCALABILITY =========="
          )

          val sizes = Seq(
            10000L,
            100000L,
            500000L,
            1000000L
          ).map(size => math.min(size, totalTrips))
            .distinct

          sizes.foreach { size =>

            println(s"\nPreparing sample of $size trips...")

            val dataDF = prepareSample(size)

            try {

              // Materialize the cached sample
              val actualSize = dataDF.count()

              require(
                actualSize == size,
                "Unexpected sample size"
              )

              evaluate(
                dataDF,
                "taxi_id",
                actualSize,
                0.05,
                "Real Taxi Scalability"
              )

            } finally {

              dataDF.unpersist(blocking = true)
            }
          }
        }

        // ======================================
        // 10. Real Data RSD Comparison
        // ======================================

        if (
          mode == "real-rsd" ||
            mode == "real-all"
        ) {

          println(
            "\n========== REAL DATA RSD COMPARISON =========="
          )

          val fixedSize =
            math.min(1000000L, totalTrips)

          println(
            s"Preparing fixed sample of $fixedSize trips..."
          )

          val dataDF = prepareSample(fixedSize)

          try {

            // Use the same cached sample for all RSDs
            val actualSize = dataDF.count()

            require(
              actualSize == fixedSize,
              "Unexpected sample size"
            )

            rsdValues.foreach { rsd =>

              evaluate(
                dataDF,
                "taxi_id",
                actualSize,
                rsd,
                "Real Taxi RSD Comparison"
              )
            }

          } finally {

            dataDF.unpersist(blocking = true)
          }
        }
      }

      println(
        "\n========== ALL SELECTED EXPERIMENTS COMPLETED =========="
      )

    } finally {

      spark.stop()
    }
  }
}