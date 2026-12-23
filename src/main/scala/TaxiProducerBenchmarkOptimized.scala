import java.util.Properties
import java.util.concurrent.{Future, TimeUnit}
import java.util.concurrent.locks.LockSupport

import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.producer.{
  KafkaProducer,
  Producer,
  ProducerRecord,
  RecordMetadata
}

import org.apache.kafka.common.serialization.StringSerializer
import com.fasterxml.jackson.databind.ObjectMapper

import java.nio.file.{Files, Path, Paths}
import java.time.OffsetDateTime

import scala.util.Using
import scala.collection.mutable.Queue
import scala.jdk.CollectionConverters._

object TaxiProducerBenchmarkOptimized {

  val topic = "taxi-trips-benchmark"

  // 1. Trip structure

  case class Trip(
                   key: String,
                   json: String,
                   eventMs: Long
                 )

  // 2. Replay settings

  case class Settings(
                       rate: Int,
                       limit: Int,
                       duplicates: Int,
                       late: Int,
                       minutes: Int
                     ) {

    require(
      rate >= 0 && rate <= 1000,
      "Rate must be 0..1000 messages/sec (0 = unpaced probe)"
    )

    require(
      limit >= 0,
      "Use 0 for all rows"
    )

    require(
      duplicates >= 0 && duplicates <= 100,
      "Duplicates must be 0..100"
    )

    require(
      late >= 0 && late < 100 && minutes > 0,
      "Invalid late settings"
    )
  }

  def main(args: Array[String]): Unit = {

    // 3. Read required program arguments

    require(
      args.length == 5 || args.length == 6,
      "Required: rate limit duplicatePct latePct delayMinutes [replayFolder]"
    )

    val cfg = Settings(
      args(0).toInt,
      args(1).toInt,
      args(2).toInt,
      args(3).toInt,
      args(4).toInt
    )

    if (LiveDemoGuard.demoProducer(args))
      LiveDemoGuard.producer { send(args, cfg) }
    else send(args, cfg)
  }

  private def send(args: Array[String], cfg: Settings): Unit = {
    val init = System.nanoTime()

    // 4. Locate prepared JSON dataset

    val folder = Paths.get(
      args.lift(5)
        .getOrElse("data/processed/taxi_replay_100k")
    )

    val (file, requested) =
      inputFile(folder, cfg.limit)

    val expected =
      requested + requested * cfg.duplicates / 100

    println(s"Input: $file")
    println(s"Original trips: $requested")
    println(s"Expected Kafka messages: $expected")

    // 5. Kafka configuration

    val props = new Properties()

    props.setProperty(
      "bootstrap.servers",
      "localhost:9092"
    )

    // 6. Verify Kafka topic

    val admin = Admin.create(props)

    try {

      val info = admin
        .describeTopics(
          java.util.Collections.singletonList(topic)
        )
        .allTopicNames()
        .get(20, TimeUnit.SECONDS)
        .get(topic)

      require(
        info.partitions().size() == 6,
        "Benchmark topic must have 6 partitions"
      )

    } finally {

      admin.close()
    }

    // 7. Optimized Kafka Producer properties

    props.setProperty(
      "key.serializer",
      classOf[StringSerializer].getName
    )

    props.setProperty(
      "value.serializer",
      classOf[StringSerializer].getName
    )

    props.setProperty("acks", "all")
    props.setProperty("enable.idempotence", "true")
    props.setProperty("linger.ms", "20")
    props.setProperty("batch.size", "65536")
    props.setProperty("compression.type", "lz4")

    // 8. Read JSON file without Spark

    Using.resource(
      Files.newBufferedReader(file)
    ) { reader =>

      val rows = readTrips(
        reader.lines().iterator().asScala,
        requested
      ).buffered

      require(
        rows.hasNext,
        "No input rows"
      )

      rows.head

      // 9. Create Kafka Producer

      val producer =
        new KafkaProducer[String, String](props)

      try {

        require(
          producer.partitionsFor(topic).size() == 6
        )

        println(s"Topic: $topic")
        println(s"Settings: $cfg")

        println(
          f"Preparation until ready: ${(System.nanoTime() - init) / 1e9}%.2f s"
        )

        replay(rows, producer, cfg)

      } finally {

        producer.close()
      }
    }
  }

  // 10. Find JSON file and verify available trips

  def inputFile(
                 folder: Path,
                 limit: Int
               ): (Path, Long) = {

    val marker = folder.resolve("_REPLAY_COUNT")

    require(
      Files.isRegularFile(marker),
      "Run DataPreparation first"
    )

    val count = Files.readString(marker)
      .trim
      .toLong

    require(
      count > 0 && limit >= 0 && limit <= count,
      s"Requested $limit trips, available $count"
    )

    val files = Using.resource(
      Files.newDirectoryStream(folder, "part-*.json")
    ) { stream =>

      stream.iterator().asScala.toList
    }

    require(
      files.size == 1,
      "Expected one sorted JSON part"
    )

    (
      files.head,
      if (limit == 0) count else limit.toLong
    )
  }

  // 11. Read trips sequentially

  def readTrips(
                 lines: Iterator[String],
                 count: Long
               ): Iterator[Trip] = {

    val mapper = new ObjectMapper()

    var previous = Long.MinValue

    (0L until count).iterator.map { index =>

      require(
        lines.hasNext,
        s"Replay file ended after $index trips"
      )

      val line = lines.next()

      val node = mapper.readTree(line)

      // Extract Kafka key

      val key = node
        .path("taxi_id")
        .asText("")

      require(
        key.trim.nonEmpty,
        s"Missing taxi_id at line ${index + 1}"
      )

      // Extract original event time

      val ms = OffsetDateTime.parse(
        node.path("trip_start_timestamp")
          .asText("")
      ).toInstant.toEpochMilli

      // Verify chronological order

      require(
        ms >= previous,
        s"Out-of-order replay at line ${index + 1}"
      )

      previous = ms

      // Forward original JSON without modification

      Trip(key, line, ms)
    }
  }

  // 12. Controlled Kafka replay

  def replay(
              rows: Iterator[Trip],
              producer: Producer[String, String],
              cfg: Settings
            ): Unit = {

    val pending =
      Queue.empty[Future[RecordMetadata]]

    val delayed =
      Queue.empty[(Trip, Long)]

    val byPartition =
      Array.fill(6)(0L)

    // Initialize counters

    var processed = 0L
    var originals = 0L
    var duplicates = 0L
    var selected = 0L
    var released = 0L
    var flushed = 0L
    var submitted = 0L

    // Optimized pacing: send small groups of messages

    val burstSize =
      if (cfg.rate > 0)
        math.max(1, cfg.rate / 10)
      else
        1

    val burstIntervalNs =
      if (cfg.rate > 0)
        burstSize.toLong * 1000000000L / cfg.rate
      else
        0L

    // Timing counters

    var pacingNs = 0L
    var ackWaitNs = 0L
    var sendCallNs = 0L
    var flushNs = 0L
    var scheduleResets = 0L

    println(s"Messages per paced burst: $burstSize")

    val start = System.nanoTime()

    var nextBurstAt = start

    def pace(): Unit = {

      if (cfg.rate > 0 && submitted % burstSize == 0) {

        val pacingStart = System.nanoTime()

        var remaining =
          nextBurstAt - pacingStart

        while (remaining > 0) {

          LockSupport.parkNanos(remaining)

          if (Thread.interrupted()) {

            throw new InterruptedException(
              "Replay interrupted"
            )
          }

          remaining =
            nextBurstAt - System.nanoTime()
        }

        val now = System.nanoTime()

        // Avoid unbounded catch-up after a stall

        if (now - nextBurstAt > burstIntervalNs) {

          nextBurstAt = now

          scheduleResets += 1
        }

        nextBurstAt += burstIntervalNs

        pacingNs += now - pacingStart
      }
    }

    // 13. Confirm Kafka acknowledgements

    def confirm(): Unit = {

      val ackStart = System.nanoTime()

      val metadata =
        pending.dequeue().get()

      ackWaitNs +=
        System.nanoTime() - ackStart

      byPartition(metadata.partition()) += 1
    }

    // 14. Asynchronous sending

    def send(t: Trip): Unit = {

      if (pending.size >= 512) {

        confirm()
      }

      pace()

      val sendStart = System.nanoTime()

      pending.enqueue(
        producer.send(
          new ProducerRecord[String, String](
            topic,
            t.key,
            t.json
          )
        )
      )

      sendCallNs +=
        System.nanoTime() - sendStart

      submitted += 1

      if (submitted % 1000 == 0) {

        println(s"Submitted: $submitted")
      }
    }

    // 15. Duplicate injection

    def original(t: Trip): Unit = {

      send(t)

      originals += 1

      if (duplicates < originals * cfg.duplicates / 100) {

        send(t)

        duplicates += 1
      }
    }

    // 16. Late data simulation

    rows.foreach { t =>

      processed += 1

      if (selected < processed * cfg.late / 100) {

        delayed.enqueue(
          (
            t,
            t.eventMs + cfg.minutes * 60000L
          )
        )

        selected += 1

      } else {

        original(t)

        while (
          delayed.nonEmpty &&
            delayed.front._2 <= t.eventMs
        ) {

          original(delayed.dequeue()._1)

          released += 1
        }
      }
    }

    // 17. Flush remaining delayed trips

    while (delayed.nonEmpty) {

      original(delayed.dequeue()._1)

      flushed += 1
    }

    // 18. Confirm all Kafka messages

    val flushStart = System.nanoTime()

    producer.flush()

    flushNs =
      System.nanoTime() - flushStart

    while (pending.nonEmpty) {

      confirm()
    }

    // 19. Calculate throughput

    val elapsed =
      (System.nanoTime() - start) / 1e9

    val total = byPartition.sum

    // 20. Verify replay consistency

    val valid = Seq(
      originals == processed,
      selected == released + flushed,
      duplicates == originals * cfg.duplicates / 100,
      total == submitted,
      total == originals + duplicates,
      delayed.isEmpty
    ).forall(_ == true)

    // 21. Print results

    println("========== Replay Results ==========")

    println(s"Original trips sent: $originals")

    if (cfg.limit > 0 && originals < cfg.limit) {

      println(
        s"WARNING: requested ${cfg.limit}, available $originals"
      )
    }

    println(s"Duplicate trips sent: $duplicates")

    println(
      f"Duplicate percentage: ${100.0 * duplicates / originals}%.2f%%"
    )

    println(s"Selected for delay: $selected")

    println(s"Released after delay: $released")

    println(s"Flushed early: $flushed")

    println(
      f"Released after delay: ${100.0 * released / processed}%.2f%%"
    )

    println(s"Remaining buffer size: ${delayed.size}")

    println(s"Total acknowledged: $total")

    val targetLabel =
      if (cfg.rate == 0)
        "unpaced (maximum available speed)"
      else
        s"${cfg.rate} messages/sec"

    println(s"Target rate: $targetLabel")

    println(
      f"Elapsed time: $elapsed%.3f seconds"
    )

    println(
      f"Actual rate: ${total / elapsed}%.2f messages/sec"
    )

    // 22. Producer timing diagnostics

    println("========== Producer Timing Breakdown ==========")

    println(
      f"Pacing wait/overhead: ${pacingNs / 1e9}%.3f s"
    )

    println(
      f"Acknowledgement wait/overhead: ${ackWaitNs / 1e9}%.3f s"
    )

    println(
      f"Kafka send call/queue overhead: ${sendCallNs / 1e9}%.3f s"
    )

    println(
      f"Final flush time: ${flushNs / 1e9}%.3f s"
    )

    println(
      s"Pacing schedule resets: $scheduleResets"
    )

    // 23. Partition distribution

    println("========== Partition Distribution ==========")

    byPartition.zipWithIndex.foreach {

      case (n, i) =>
        println(s"Partition $i: $n")
    }

    println(s"Replay consistency check: $valid")

    require(
      valid,
      "Replay verification failed"
    )
  }
}