import java.nio.channels.{FileChannel, FileLock, OverlappingFileLockException}
import java.nio.file.{Files, Paths, StandardOpenOption}
import scala.util.Using
import com.mongodb.client.MongoClients
import org.bson.Document

/** Windows byte ranges shared with dashboard/live_reset.py. The file is never
  * unlinked: only a live OS lock, never its presence, represents ownership. */
object TaxiEnvironment {
  val database = "chicago_taxi_final"
  val port = sys.env.getOrElse("TAXI_FINAL_PORT", "27017").toInt
  require(port >= 1 && port <= 65535, "Invalid local MongoDB port")
  val uri = s"mongodb://localhost:$port"
  val root = Paths.get("runtime", database, s"mongo-$port", "taxi-trips-benchmark")
  val saved = "live_demo_final_10k_01"
  val session = sys.env.getOrElse("TAXI_LIVE_RUN", saved)
  val validation = session.startsWith("live_demo_check_")
  val target = if (validation) 1000 else 10000
  val demand = if (validation) session + "_demand" else "live_demo_demand_metrics"
  val rejected = if (validation) session + "_rejected" else "live_demo_rejected_trips"
  def requireFresh(): Unit =
    require(session.matches("live_demo_(show|check)_[A-Za-z0-9_-]{1,28}"),
      "Saved results are read-only. Set a fresh TAXI_LIVE_RUN in all three applications.")
  def checkAvailable(id: String, collections: Seq[String]): Unit = {
    Using.resource(MongoClients.create(uri + "/?serverSelectionTimeoutMS=5000")) { client =>
      val db = client.getDatabase(database)
      require(!collections.exists(name => db.getCollection(name)
        .find(new Document("benchmark_run", id)).limit(1).first() != null),
        "Run already exists. Choose an unused run ID.")
    }
  }
}

object LiveDemoGuard {
  val run = TaxiEnvironment.session
  private val parent = TaxiEnvironment.root.resolve("live_demo")
  private val dir = parent.resolve(run)
  private val busy = "Live Demo is busy. Wait for cleanup or stop the previous demo jobs."
  private val dirty = "Previous demo data or checkpoint exists. Stop both jobs and use Clean Live Demo first."

  def demoProducer(args: Array[String]): Boolean =
    if (run == TaxiEnvironment.saved) args.sameElements(Array("500", "10000", "0", "0", "45"))
    else {
      TaxiEnvironment.requireFresh()
      require(args.sameElements(Array("500", TaxiEnvironment.target.toString, "0", "0", "45")),
        "Producer arguments do not match this session. For benchmarks unset TAXI_LIVE_RUN.")
      true
    }

  private def acquire(ch: FileChannel, slot: Long): FileLock = {
    val lock = try ch.tryLock(slot, 1L, false)
               catch { case _: OverlappingFileLockException => null }
    if (lock == null) throw new IllegalStateException(busy)
    lock
  }

  private def guarded(slot: Long)(body: FileChannel => Unit): Unit = {
    TaxiEnvironment.requireFresh()
    require(Files.isRegularFile(Paths.get("dashboard", "live_reset.py")),
      "Start Live Demo from the project root.")
    Files.createDirectories(parent)
    require(parent.toRealPath() == parent.toAbsolutePath.normalize(),
      "Unexpected live checkpoint path. Check the project directory.")
    Using.resource(FileChannel.open(parent.resolve("." + run + ".lock"),
      StandardOpenOption.CREATE, StandardOpenOption.WRITE, java.nio.file.LinkOption.NOFOLLOW_LINKS)) { ch =>
      acquire(ch, slot) // channel close releases every held range, also on failure
      body(ch)
    }
  }

  private def storedResults(): Boolean =
    Using.resource(MongoClients.create(TaxiEnvironment.uri + "/?serverSelectionTimeoutMS=5000")) { client =>
      val db = client.getDatabase(TaxiEnvironment.database)
      Seq(TaxiEnvironment.demand, TaxiEnvironment.rejected).exists { name =>
        db.getCollection(name).find(new Document("benchmark_run", run)).limit(1).first() != null
      }
    }

  def streaming(hasRecords: => Boolean = storedResults())(body: (() => Unit) => Unit): Unit =
    guarded(0) { ch =>
      acquire(ch, 1).release()
      require(Files.notExists(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS) && !hasRecords, dirty)
      body(() => { acquire(ch, 2); () })
    }

  def producer(body: => Unit): Unit = guarded(1) { ch =>
    // Slot 2 is held only after both queries report READY. Slot 1 prevents
    // another stream generation from starting while this producer is alive.
    val probe = ch.tryLock(2L, 1L, false)
    if (probe != null) {
      probe.release()
      throw new IllegalStateException("Start Live Demo Streaming and wait for READY before Producer.")
    }
    require(Files.isDirectory(dir, java.nio.file.LinkOption.NOFOLLOW_LINKS) &&
      Files.notExists(dir.resolve("_LIVE_STOPPED")), "Streaming stopped. Clean the demo and wait for READY.")
    try Files.createFile(dir.resolve("_PRODUCER_STARTED"))
    catch { case _: java.nio.file.FileAlreadyExistsException =>
      throw new IllegalStateException("Producer already started. Stop both jobs and clean before another replay.")
    }
    body
  }
}
