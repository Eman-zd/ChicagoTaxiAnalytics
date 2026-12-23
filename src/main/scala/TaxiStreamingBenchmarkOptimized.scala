import java.nio.file.{Files, Paths, StandardOpenOption}
import java.util.Properties
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{
  AtomicBoolean,
  AtomicLong,
  AtomicReference
}

import org.apache.kafka.clients.admin.{Admin, OffsetSpec}
import org.apache.kafka.common.TopicPartition
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.types._

import scala.jdk.CollectionConverters._

object TaxiStreamingBenchmarkOptimized {

  private val topic = "taxi-trips-benchmark"
  private val broker = "localhost:9092"

  // 1. Capture current Kafka offsets

  def snapshot(): String = {

    val props = new Properties()

    props.setProperty("bootstrap.servers", broker)

    val admin = Admin.create(props)

    try {

      val parts = admin
        .describeTopics(
          java.util.Collections.singletonList(topic)
        )
        .allTopicNames()
        .get(20, TimeUnit.SECONDS)
        .get(topic)
        .partitions()
        .asScala

      require(
        parts.size == 6,
        "Expected six partitions"
      )

      val offsets = parts.iterator.map(p =>
        new TopicPartition(topic, p.partition()) ->
          OffsetSpec.latest()
      ).toMap

      val ends = admin
        .listOffsets(offsets.asJava)
        .all()
        .get(20, TimeUnit.SECONDS)

      val entries = (0 until 6).map { id =>

        val end = ends
          .get(new TopicPartition(topic, id))
          .offset()

        "\"" + id + "\":" + end

      }.mkString(",")

      s"""{"$topic":{$entries}}"""

    } finally {

      admin.close()
    }
  }

  def main(args: Array[String]): Unit = {

    // 2. Configure experiment

    require(
      args.length == 2 || args.length == 3,
      "Arguments: expectedMessages runName [benchmark|live]"
    )

    val mode = args.lift(2).getOrElse("benchmark")

    require(
      Set("benchmark", "live").contains(mode),
      "Invalid execution mode"
    )

    val isLive = mode == "live"

    val expected = args(0).toLong

    val run = args(1)

    require(
      expected > 0 &&
        run.matches("[a-zA-Z0-9_-]{1,50}"),
      "Invalid count or run name"
    )

    require(
      !isLive || run.startsWith("live_demo_"),
      "Live run name must start with live_demo_"
    )

    if (isLive) {
      require(run == LiveDemoGuard.run && expected == TaxiEnvironment.target,
        "Check the session ID, target and TAXI_LIVE_RUN")
      LiveDemoGuard.streaming() { ready => execute(mode, isLive, run, expected, ready) }
    } else {
      require(!run.startsWith("live_demo_"), "Use live mode for a live session.")
      TaxiEnvironment.checkAvailable(run, Seq("benchmark_demand_metrics", "benchmark_rejected_trips"))
      execute(mode, isLive, run, expected, () => ())
    }
  }

  private def execute(mode: String, isLive: Boolean, run: String, expected: Long, ready: () => Unit): Unit = {
    val offsets = snapshot()

    // 3. Create separate checkpoint directory

    val checkpointFolder =
      if (isLive) "live_demo"
      else "taxi_benchmark"

    val parent = Files.createDirectories(
      TaxiEnvironment.root.resolve(checkpointFolder)
    )

    val dir = Files.createDirectory(
      parent.resolve(run)
    )

    Files.writeString(
      dir.resolve("start.json"),
      offsets
    )

    // 4. Create optimized Spark Session

    val spark = SparkSession.builder()
      .appName("Taxi Streaming Benchmark Optimized")
      .master("local[2]")
      .config(
        "spark.sql.session.timeZone",
        "America/Chicago"
      )
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      // 5. Define JSON schema

      val schema = new StructType()
        .add("trip_id", StringType)
        .add("taxi_id", StringType)
        .add("trip_start_timestamp", TimestampType)
        .add("trip_end_timestamp", TimestampType)
        .add("pickup_community_area", IntegerType)
        .add("dropoff_community_area", IntegerType)
        .add("trip_seconds", IntegerType)
        .add("trip_miles", DoubleType)
        .add("_corrupt_record", StringType)

      // 6. Read streaming data from Kafka

      val messages = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", broker)
        .option("subscribe", topic)
        .option("startingOffsets", offsets)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "5000")
        .load()
        .selectExpr(
          "CAST(key AS STRING) AS kafka_key",
          "CAST(value AS STRING) AS raw_message",
          "topic",
          "partition",
          "offset"
        )

        // 7. Parse JSON messages

        .withColumn(
          "trip",
          from_json(
            col("raw_message"),
            schema,
            Map(
              "mode" -> "PERMISSIVE",
              "columnNameOfCorruptRecord" ->
                "_corrupt_record"
            )
          )
        )
        .withColumn(
          "bad_json",
          col("trip").isNull ||
            col("trip._corrupt_record").isNotNull
        )
        .select(
          "kafka_key",
          "raw_message",
          "topic",
          "partition",
          "offset",
          "bad_json",
          "trip.*"
        )

      // 8. Validate trip fields

      def missing(field: String) =
        col(field).isNull ||
          length(trim(col(field))) === 0

      val checked = messages.withColumn(
        "errors",
        concat_ws(
          "; ",

          when(
            missing("trip_id"),
            "Missing Trip ID"
          ),

          when(
            missing("taxi_id"),
            "Missing Taxi ID"
          ),

          when(
            col("trip_start_timestamp").isNull,
            "Missing Start Timestamp"
          ),

          when(
            col("trip_end_timestamp").isNull,
            "Missing End Timestamp"
          ),

          when(
            col("pickup_community_area").isNull ||
              !col("pickup_community_area").between(1, 77),
            "Invalid Pickup Area"
          ),

          when(
            col("trip_seconds").isNull ||
              col("trip_seconds") <= 0,
            "Invalid Trip Duration"
          ),

          when(
            col("trip_miles").isNull ||
              col("trip_miles") <= 0,
            "Invalid Trip Distance"
          )
        )
      )

      // 9. Separate rejected records

      val rejected = checked
        .filter(
          col("bad_json") ||
            col("errors") =!= ""
        )
        .select(
          col("kafka_key"),
          col("raw_message"),
          col("topic"),
          col("partition"),
          col("offset"),

          when(
            col("bad_json"),
            "INVALID_JSON"
          ).otherwise(
            "INVALID_FIELDS"
          ).as("rejection_type"),

          when(
            col("bad_json"),
            "Malformed or invalid JSON"
          ).otherwise(
            col("errors")
          ).as("rejection_reason")
        )
        .withColumn(
          "_id",
          concat_ws(
            "_",
            lit(run),
            col("topic"),
            col("partition"),
            col("offset")
          )
        )

      // 10. Process valid trips

      val demand = checked
        .filter(
          !col("bad_json") &&
            col("errors") === ""
        )
        .select(
          "trip_id",
          "taxi_id",
          "trip_start_timestamp",
          "pickup_community_area"
        )

        // Apply watermark

        .withWatermark(
          "trip_start_timestamp",
          "30 minutes"
        )

        // Remove duplicate trips

        .dropDuplicatesWithinWatermark("trip_id")

        // Sliding window aggregation

        .groupBy(
          window(
            col("trip_start_timestamp"),
            "1 hour",
            "15 minutes"
          ),
          col("pickup_community_area")
        )

        // Trip count and HyperLogLog++

        .agg(
          count("*").as("trip_count"),

          approx_count_distinct(
            col("taxi_id"),
            0.05
          ).as("estimated_distinct_taxis")
        )

        // Flatten window fields

        .select(
          col("window.start").as("window_start"),
          col("window.end").as("window_end"),
          col("pickup_community_area"),
          col("trip_count"),
          col("estimated_distinct_taxis")
        )

        // Generate stable document ID

        .withColumn(
          "_id",
          concat_ws(
            "_",
            lit(run),
            col("pickup_community_area"),
            unix_timestamp(col("window_start")),
            unix_timestamp(col("window_end"))
          )
        )

      // 11. Initialize performance counters

      val demandRows = new AtomicLong()

      val rejectRows = new AtomicLong()

      val demandReady = new AtomicBoolean(false)

      val rejectReady = new AtomicBoolean(false)

      val error = new AtomicReference[Throwable]()

      // 12. Streaming Query Listener

      spark.streams.addListener(
        new StreamingQueryListener {

          override def onQueryStarted(
                                       e: StreamingQueryListener.QueryStartedEvent
                                     ): Unit = ()

          override def onQueryIdle(
                                    e: StreamingQueryListener.QueryIdleEvent
                                  ): Unit = ()

          override def onQueryTerminated(
                                          e: StreamingQueryListener.QueryTerminatedEvent
                                        ): Unit = {

            e.exception.foreach(
              msg => System.err.println(msg)
            )
          }

          override def onQueryProgress(
                                        e: StreamingQueryListener.QueryProgressEvent
                                      ): Unit = {

            val p = e.progress

            try {

              // Save performance metrics

              Files.writeString(
                dir.resolve("progress.jsonl"),
                p.json + "\n",
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
              )

              val counter =
                if (p.name == "DemandBenchmark")
                  demandRows
                else
                  rejectRows

              val total = counter.addAndGet(
                p.numInputRows
              )

              // Verify initial empty batches

              if (p.batchId == 0L) {

                require(
                  p.numInputRows == 0L,
                  "Unexpected messages before READY. Stop concurrent producers."
                )

                if (p.name == "DemandBenchmark") {

                  demandReady.set(true)

                } else if (p.name == "RejectBenchmark") {

                  rejectReady.set(true)
                }
              }

              // Display streaming performance

              println(
                s"${p.name} batch=${p.batchId} " +
                  s"input=${p.numInputRows} " +
                  s"cumulativeInput=$total " +
                  s"durationMs=${p.batchDuration} " +
                  s"processedRowsPerSecond=${p.processedRowsPerSecond} " +
                  s"eventTime=${p.eventTime}"
              )

              // Display state operator metrics

              p.stateOperators.foreach { s =>

                println(
                  s"${s.operatorName} " +
                    s"rows=${s.numRowsTotal} " +
                    s"bytes=${s.memoryUsedBytes} " +
                    s"watermarkDrops=${s.numRowsDroppedByWatermark} " +
                    s"custom=${s.customMetrics}"
                )
              }

            } catch {

              case scala.util.control.NonFatal(ex) =>

                error.compareAndSet(null, ex)
            }
          }
        }
      )

      // 13. MongoDB streaming sink

      def start(
                 df: DataFrame,
                 name: String,
                 collection: String
               ) = {

        df.withColumn(
            "benchmark_run",
            lit(run)
          )
          .writeStream
          .queryName(name)
          .format("mongodb")
          .outputMode("append")
          .option(
            "connection.uri",
            TaxiEnvironment.uri
          )
          .option("database", TaxiEnvironment.database)
          .option("collection", collection)
          .option(
            "checkpointLocation",
            dir.resolve(name).toString
          )
          .option("operationType", "replace")
          .option("idFieldList", "_id")
          .option("upsertDocument", "true")
          .start()
      }

      // 14. Start demand query

      val demandCollection =
        if (isLive) TaxiEnvironment.demand
        else "benchmark_demand_metrics"

      val q1 = start(
        demand,
        "DemandBenchmark",
        demandCollection
      )

      // 15. Start rejected records query

      val rejectedCollection =
        if (isLive) TaxiEnvironment.rejected
        else "benchmark_rejected_trips"

      val q2 = start(
        rejected,
        "RejectBenchmark",
        rejectedCollection
      )

      println(s"Execution mode: $mode")

      println(s"Demand collection: $demandCollection")

      println(s"Rejected collection: $rejectedCollection")

      println(
        "Waiting for both initial empty micro-batches..."
      )

      // Wait until both queries are ready

      while (
        !demandReady.get() ||
          !rejectReady.get()
      ) {

        if (error.get() != null)
          throw error.get()

        if (spark.streams.awaitAnyTermination(1000L))
          throw new IllegalStateException(
            "A query stopped before READY"
          )
      }

      ready()
      println(
        s"READY - start TaxiProducerBenchmarkOptimized now. " +
          s"Run=$run expected=$expected"
      )

      println(
        s"Progress log: ${dir.toAbsolutePath.resolve("progress.jsonl")}"
      )

      // 16. Wait for all expected messages

      while (
        demandRows.get() < expected ||
          rejectRows.get() < expected
      ) {

        if (error.get() != null)
          throw error.get()

        if (spark.streams.awaitAnyTermination(1000L))
          throw new IllegalStateException(
            "A query stopped early"
          )
      }

      // 17. Process remaining available batches

      q1.processAllAvailable()

      q2.processAllAvailable()

      if (error.get() != null)
        throw error.get()

      // 18. Verify input counts

      require(
        demandRows.get() == expected &&
          rejectRows.get() == expected,
        "Input mismatch. Check producer settings or concurrent senders."
      )

      println(
        s"INPUT VERIFIED: $expected messages per query. Run=$run"
      )

      println(
        "RejectBenchmark counts inputs inspected, not rejected documents."
      )

    } finally {

      // 19. Stop both queries and Spark

      try {

        spark.streams.active.foreach(_.stop())

      } finally {

        spark.stop()
      }

      // 20. Confirm live session has stopped
      // before allowing dashboard cleanup

      if (isLive) {

        Files.writeString(
          dir.resolve("_LIVE_STOPPED"),
          run,
          StandardOpenOption.CREATE_NEW
        )

        println(
          s"LIVE STOPPED: $run - cleanup is now available"
        )
      }
    }
  }
}