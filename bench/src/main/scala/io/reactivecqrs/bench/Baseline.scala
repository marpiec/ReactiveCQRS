package io.reactivecqrs.bench

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.time.{Instant, LocalDate}
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue, CountDownLatch, Executors, TimeUnit}

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.cluster.{ClusterSerializer, MessageSize}
import io.reactivecqrs.core.commandhandler.AggregateCommandBusActor.PassivateAggregate
import io.reactivecqrs.core.eventstore.NewEvents
import org.apache.pekko.actor.{ActorRef, ExtendedActorSystem}
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout
import scalikejdbc._

import scala.collection.mutable.ListBuffer
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Random, Success, Try}

/**
  * The performance baseline of docs/IMPLEMENTATION-PLAN.md §7, run end to end against PostgreSQL:
  * `sbt "bench/run baseline-M1"` writes docs/perf/baseline-M1.md. Sizes can follow the name as `key=value` arguments
  * named like the fields of `Config`, for example `sbt "bench/run smoke workers=2 restoreSizes=100,1000 soakSeconds=5"`.
  */
object Baseline {

  case class Config(workers: Int = 16,
                    commandsPerWorker: Int = 200,
                    contendedCommandsPerWorker: Int = 50,
                    noteSize: Int = 200,
                    rebuildAggregates: Int = 1000,
                    rebuildEventsPerAggregate: Int = 100,
                    restoreSizes: Seq[Int] = Seq(1000, 10000, 100000, 500000),
                    soakSeconds: Int = 60,
                    soakAggregates: Int = 20000,
                    soakEventsPerAggregate: Int = 10,
                    soakFailingSeconds: Int = 30,
                    restartCycles: Int = 5,
                    burstCommands: Int = 10000,
                    longAggregateEvents: Int = 50000,
                    largeSize: Int = 5000000,
                    largeCommands: Int = 20,
                    heavyMillis: Int = 5000,
                    scenarios: Set[String] = Set.empty,
                    jsonRuns: Int = 3,
                    jsonCalls: Int = 1000000,
                    jsonCommands: Int = 100000,
                    jsonRestoreEvents: Int = 50000,
                    jsonRebuildEvents: Int = 1000000,
                    jsonDocuments: Int = 100000)

  private def configFrom(arguments: Seq[String]): Config = {
    val named = arguments.map(_.split("=", 2)).collect { case Array(key, value) => key -> value }.toMap
    def int(key: String, default: Int): Int = named.get(key).map(_.toInt).getOrElse(default)
    val defaults = Config()
    Config(int("workers", defaults.workers), int("commandsPerWorker", defaults.commandsPerWorker),
      int("contendedCommandsPerWorker", defaults.contendedCommandsPerWorker), int("noteSize", defaults.noteSize),
      int("rebuildAggregates", defaults.rebuildAggregates), int("rebuildEventsPerAggregate", defaults.rebuildEventsPerAggregate),
      named.get("restoreSizes").map(_.split(",").toSeq.map(_.trim.toInt)).getOrElse(defaults.restoreSizes),
      int("soakSeconds", defaults.soakSeconds), int("soakAggregates", defaults.soakAggregates),
      int("soakEventsPerAggregate", defaults.soakEventsPerAggregate), int("soakFailingSeconds", defaults.soakFailingSeconds),
      int("restartCycles", defaults.restartCycles), int("burstCommands", defaults.burstCommands),
      int("longAggregateEvents", defaults.longAggregateEvents), int("largeSize", defaults.largeSize), int("largeCommands", defaults.largeCommands),
      int("heavyMillis", defaults.heavyMillis),
      named.get("scenarios").map(_.split(",").map(_.trim).toSet).getOrElse(defaults.scenarios),
      int("jsonRuns", defaults.jsonRuns), int("jsonCalls", defaults.jsonCalls), int("jsonCommands", defaults.jsonCommands),
      int("jsonRestoreEvents", defaults.jsonRestoreEvents), int("jsonRebuildEvents", defaults.jsonRebuildEvents),
      int("jsonDocuments", defaults.jsonDocuments))
  }

  private val userId = UserId(1)
  private val askTimeout: Timeout = Timeout(120.seconds)

  def main(args: Array[String]): Unit = {
    java.util.Locale.setDefault(java.util.Locale.ROOT) // decimal points in the report, whatever the machine's locale
    val reportName = args.headOption.getOrElse("run-" + LocalDate.now)
    val config = configFrom(args.toSeq.drop(1))
    val report = new Report(reportName, config, args.toSeq.drop(1))
    BenchDatabase.init()
    StatementCounter.install()
    try {
      val stores = new BenchStores
      report.environment(DatabaseCounters.serverVersion())

      // `scenarios=commands,contended,serial,rebuild,restore,soak,deliverySoak,burst,long,large,heavy` runs only those; all by default.
      def runs(scenario: String): Boolean = config.scenarios.isEmpty || config.scenarios.contains(scenario)
      if (runs("commands")) {
        val withProjections = startup(stores, report)
        commandsOnManyAggregates("Commands on many aggregates, two projections", withProjections, config, report, projections = true)
        shutdownDelivered(withProjections)
      }
      if (runs("commands") || runs("contended")) {
        val plain = new BenchSystem("plain", stores, projections = false)
        if (runs("commands")) commandsOnManyAggregates("Commands on many aggregates, no subscribers", plain, config, report, projections = false)
        if (runs("contended")) commandsOnOneAggregate("Concurrent commands on one aggregate", plain, config, report,
          "Conflicting commands are re-run with jittered back-off, at most 10 times (D37).")
        plain.shutdown()
      }
      if (runs("serial")) {
        val serial = new BenchSystem("serial", stores, projections = false, context = new SerialCounterContext)
        commandsOnManyAggregates("Commands on many aggregates, no subscribers, serial mode (R8)", serial, config, report, projections = false)
        commandsOnOneAggregate("Concurrent commands on one aggregate, serial mode (R8)", serial, config, report,
          "Each command waits for the one before it on the aggregate; none conflicts, none is re-run.")
        serial.shutdown()
      }
      if (runs("rebuild")) rebuild(stores, config, report)
      if (runs("restore")) restore(stores, config, report)
      if (runs("soak")) soak(stores, config, report)
      if (runs("deliverySoak")) deliverySoak(stores, config, report)
      if (runs("burst")) burst(stores, config, report)
      if (runs("long")) longAggregate(stores, config, report)
      if (runs("large")) large(stores, config, report)
      if (runs("heavy")) heavy(stores, config, report)
      // Short JSON keys (§7.1): a comparison with a report of its own, so only when listed.
      if (config.scenarios.contains("jsonNames")) JsonNames.run(stores, config, report)
      // CR-8: a final-state build on 1, 2, 4 and 8 threads, only when listed.
      if (config.scenarios.contains("restoreThreads")) restoreThreads(stores, config, report)
    } finally {
      BenchDatabase.drop()
    }
    val file = report.write()
    println(report.text)
    println("Report written to " + file)
    sys.exit(0)
  }

  // ---- scenarios ----

  private def startup(stores: BenchStores, report: Report): BenchSystem = {
    val started = System.nanoTime()
    val system = new BenchSystem("startup", stores, projections = true)
    send(system.counters, CreateCounter(userId))
    val firstReply = System.nanoTime() - started
    val projected = awaitUntil(120.seconds)(rows(system.progressTable) >= 1)
    report.section("Startup to ready", Seq("Measure", "Value"), Seq(
      Seq("first command answered", millis(firstReply)),
      Seq("first event seen by a projection", projected.map(_ => millis(System.nanoTime() - started)).getOrElse("not within 120 s"))),
      "A new system with two projections; the event bus waits for its subscribers before it publishes.")
    system
  }

  private def commandsOnManyAggregates(title: String, system: BenchSystem, config: Config, report: Report, projections: Boolean): Unit = {
    val note = "n" * config.noteSize
    val counters = parallel(config.workers)(_ => created(system))
    // Warm-up, not measured: classes, connections, actors.
    parallel(config.workers)(w => (1 to 20).foreach(_ => send(system.counters, Increment(userId, counters(w), note))))
    awaitProjection(system, projections, counters.size * 20L)

    DatabaseCounters.settle()
    val statementsBefore = StatementCounter.current
    val commitsBefore = DatabaseCounters.committedTransactions()
    val latencies = new Latencies
    val outcomes = new Outcomes
    val started = System.nanoTime()
    parallel(config.workers)(w => (1 to config.commandsPerWorker).foreach { _ =>
      val before = System.nanoTime()
      outcomes.add(send(system.counters, Increment(userId, counters(w), note)))
      latencies.record(System.nanoTime() - before)
    })
    val loadNanos = System.nanoTime() - started
    val commands = config.workers.toLong * config.commandsPerWorker
    val caughtUp = awaitProjection(system, projections, counters.size * (20L + config.commandsPerWorker))
    val projectionNanos = System.nanoTime() - started
    DatabaseCounters.settle()
    val statements = StatementCounter.current - statementsBefore
    val commits = DatabaseCounters.committedTransactions() - commitsBefore

    val rowsOut = ListBuffer(
      Seq("commands", s"$commands (${config.workers} callers, each on its own aggregate, one command at a time)"),
      Seq("outcomes", outcomes.summary),
      Seq("latency p50 / p95 / p99 / max", latencySummary(latencies)),
      Seq("throughput", f"${commands / seconds(loadNanos)}%.0f commands/s = events/s"),
      Seq("SQL statements per command", f"${statements.toDouble / commands}%.1f" + (if (projections) " (including the two projections)" else "")),
      Seq("committed transactions per command", f"${commits.toDouble / commands}%.1f (pg_stat_database; autocommit reads count too)"))
    if (projections) {
      rowsOut += Seq("projection throughput", caughtUp.map(_ => f"${commands / seconds(projectionNanos)}%.0f events/s (events-based projection, from load start until it caught up)").getOrElse("did not catch up within 120 s"))
      rowsOut += Seq("projection lag after the last command", caughtUp.map(_ => millis(projectionNanos - loadNanos)).getOrElse("-"))
    }
    report.section(title, Seq("Measure", "Value"), rowsOut.toSeq, s"Each command adds one event with a ${config.noteSize}-character note.")
  }

  private def commandsOnOneAggregate(title: String, system: BenchSystem, config: Config, report: Report, about: String): Unit = {
    val note = "n" * config.noteSize
    val counter = created(system)
    val latencies = new Latencies
    val outcomes = new Outcomes
    val started = System.nanoTime()
    parallel(config.workers)(_ => (1 to config.contendedCommandsPerWorker).foreach { _ =>
      val before = System.nanoTime()
      outcomes.add(send(system.counters, Increment(userId, counter, note)))
      latencies.record(System.nanoTime() - before)
    })
    val loadNanos = System.nanoTime() - started
    val commands = config.workers.toLong * config.contendedCommandsPerWorker
    val stored = DB.readOnly { implicit session => sql"SELECT count(*) - 1 FROM events WHERE aggregate_id = ${counter.asLong}".map(_.long(1)).single().get }
    report.section(title, Seq("Measure", "Value"), Seq(
      Seq("commands", s"$commands (${config.workers} callers at once, all on one aggregate, `ConcurrentCommand`)"),
      Seq("outcomes", outcomes.summary),
      Seq("events stored", stored.toString),
      Seq("latency p50 / p95 / p99 / max", latencySummary(latencies)),
      Seq("throughput", f"${commands / seconds(loadNanos)}%.0f commands/s")),
      about)
  }

  private def rebuild(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    val written = (1 to config.rebuildAggregates).map(i => AggregateId(2000000000L + i))
    val writeStarted = System.nanoTime()
    written.foreach(id => writeHistory(stores, id, config.rebuildEventsPerAggregate, note))
    val writeNanos = System.nanoTime() - writeStarted
    val expectedIncrements = DB.readOnly { implicit session =>
      sql"SELECT (SELECT count(*) FROM events) - (SELECT count(*) FROM aggregates WHERE base_order = 1)".map(_.long(1)).single().get
    }
    val allEvents = DB.readOnly { implicit session => sql"SELECT count(*) FROM events".map(_.long(1)).single().get }

    System.gc()
    val heapBefore = Heap.usedAfterGc()
    Heap.resetPeak()
    val started = System.nanoTime()
    val system = new BenchSystem("rebuild", stores, projections = true, managed = true)
    val incrementsNanos = awaitUntil(20.minutes)(system.projectedIncrements() >= expectedIncrements).map(_ => System.nanoTime() - started)
    val builtNanos = awaitUntil(20.minutes)(system.built()).map(_ => System.nanoTime() - started)
    val peak = Heap.peak()
    system.shutdown()

    report.section("Projection rebuild (the M4 builder)", Seq("Measure", "Value"), Seq(
      Seq("events in the store", s"$allEvents (${config.rebuildAggregates} aggregates of ${config.rebuildEventsPerAggregate} events written for this, plus the earlier scenarios' events)"),
      Seq("until the events-based projection had every event", incrementsNanos.map(millis).getOrElse("not within 20 minutes")),
      Seq("until both projections were built and switched", builtNanos.map(millis).getOrElse("not within 20 minutes")),
      Seq("rebuild throughput (events-based projection)", incrementsNanos.map(nanos => f"${allEvents / seconds(nanos)}%.0f events/s").getOrElse("-")),
      Seq("heap before / peak during", s"${Heap.mb(heapBefore)} / ${Heap.mb(peak)}"),
      Seq("writing the history directly through the event store", f"${config.rebuildAggregates.toLong * config.rebuildEventsPerAggregate / seconds(writeNanos)}%.0f events/s (batches of up to 1000 events per transaction)")),
      "Two new managed projections of the counters, built from the store when they start (D57–D62): the events-based one " +
        "a counter at a time, read on four threads (D96), in chunks of 1 000 events applied in one transaction each; the state-only one from each counter's " +
        "final state (D62). Times count from the start of the system.")
  }

  private def restoreThreads(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    (1 to config.rebuildAggregates).foreach(i => writeHistory(stores, AggregateId(4000000000L + i), config.rebuildEventsPerAggregate, note))
    val (aggregates, events) = DB.readOnly { implicit session =>
      (sql"SELECT count(*) FROM aggregates WHERE base_order = 1".map(_.long(1)).single().get, sql"SELECT count(*) FROM events".map(_.long(1)).single().get)
    }
    // The first build only warms the JVM and the caches; it is not reported.
    val rows = Seq(1, 1, 2, 4, 8).zipWithIndex.map { case (threads, run) =>
      val started = System.nanoTime()
      val system = new BenchSystem("restore" + run, stores, projections = true, managed = true,
        builder = io.reactivecqrs.core.rebuild.ProjectionBuilder.BuilderSettings(restoreThreads = threads), stateOnly = true)
      val builtNanos = awaitUntil(20.minutes)(system.built()).map(_ => System.nanoTime() - started)
      system.shutdown()
      Seq(threads.toString, builtNanos.map(millis).getOrElse("not within 20 minutes"),
        builtNanos.map(nanos => f"${aggregates / seconds(nanos)}%.0f aggregates/s").getOrElse("-"),
        builtNanos.map(nanos => f"${events / seconds(nanos)}%.0f events/s").getOrElse("-"))
    }.drop(1)
    report.section("Final-state build on several threads (CR-8)", Seq("restoreThreads", "until built and switched", "aggregates restored", "events read"), rows,
      s"A new managed state-only projection of the counters, built from each one's final state (D62), once per thread count: " +
        s"$aggregates aggregates, $events events in the store (${config.rebuildAggregates} counters of ${config.rebuildEventsPerAggregate} events " +
        "written for this, plus the earlier scenarios'). No snapshots, so each restore reads every event of its counter. " +
        "Times count from the start of the system, after a first build on one thread that warms the JVM and the caches.")
  }

  private def restore(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    val system = new BenchSystem("restore", stores, projections = false, context = new SnapshottingCounterContext)
    val rowsOut = config.restoreSizes.zipWithIndex.map { case (size, i) =>
      val id = AggregateId(3000000000L + i)
      writeHistory(stores, id, size, note)
      val heapBefore = Heap.usedAfterGc()
      Heap.resetPeak()
      val statementsBefore = StatementCounter.current
      val started = System.nanoTime()
      val restored = Try(Await.result((system.counters ? GetAggregate(id))(Timeout(10.minutes)), 11.minutes).asInstanceOf[Try[Aggregate[Counter]]].get)
      val nanos = System.nanoTime() - started
      val statements = StatementCounter.current - statementsBefore
      val peak = Heap.peak()
      val outcome = restored.map(a => if (a.version.asInt == size) "ok" else "version " + a.version.asInt).getOrElse("failed: " + restored.failed.get.getMessage)
      // D30: the owner stops, writing a snapshot of the state it restored; the next owner reads it, not the history.
      system.counters ! PassivateAggregate(id)
      awaitUntil(1.minute)(DB.readOnly { implicit session => sql"SELECT count(*) FROM snapshots WHERE aggregate_id = ${id.asLong}".map(_.int(1)).single().get } == 1)
      val fromSnapshotStarted = System.nanoTime()
      val again = Try(Await.result((system.counters ? GetAggregate(id))(Timeout(1.minute)), 2.minutes).asInstanceOf[Try[Aggregate[Counter]]].get)
      val fromSnapshot = if (again.toOption.exists(_.version.asInt == size)) millis(System.nanoTime() - fromSnapshotStarted) else "failed"
      Seq(size.toString, millis(nanos), f"${size / seconds(nanos)}%.0f", s"${Heap.mb(heapBefore)} / ${Heap.mb(peak)}", statements.toString, outcome, fromSnapshot)
    }
    system.shutdown()
    report.section("Aggregate restore", Seq("Events", "Restore time", "Events/s", "Heap before / peak", "SQL statements", "Result", "From a snapshot (D30)"), rowsOut,
      s"A new owner reads one aggregate's whole history; then it stops, writing a snapshot, and a new owner restores from that. Events carry a ${config.noteSize}-character note.")
  }

  private def soak(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    val system = new BenchSystem("soak", stores, projections = true)
    val counters = parallel(config.workers)(_ => created(system))
    awaitProjection(system, projections = true, 0)
    val heapStart = Heap.usedAfterGc()
    val sent = new AtomicLong()
    val deadline = System.nanoTime() + config.soakSeconds.seconds.toNanos
    parallel(config.workers)(w => while (System.nanoTime() < deadline) {
      send(system.counters, Increment(userId, counters(w), note))
      sent.incrementAndGet()
    })
    val loadEnded = System.nanoTime()
    val heapAfterLoad = Heap.usedAfterGc()
    // Commands can come faster than the projections apply them (F93): the idle heap is measured once they caught up.
    val caughtUp = awaitUntil(20.minutes)(system.projectedIncrements() >= sent.get)
    val catchUpNanos = System.nanoTime() - loadEnded
    Thread.sleep(20000)
    val heapIdle = Heap.usedAfterGc()
    shutdownDelivered(system)
    report.section("Memory over a soak run", Seq("Measure", "Value"), Seq(
      Seq("load", s"${sent.get} commands in ${config.soakSeconds} s from ${config.workers} callers, two projections"),
      Seq("projections caught up", caughtUp.map(_ => millis(catchUpNanos) + " after the load").getOrElse("not within 20 minutes")),
      Seq("heap after GC: before / right after the load / caught up and 20 s idle", s"${Heap.mb(heapStart)} / ${Heap.mb(heapAfterLoad)} / ${Heap.mb(heapIdle)}")),
      "Growth that stays after the idle period points at bookkeeping that is never released (KNOWN-ISSUES §C); the heap right " +
        "after the load holds the projections' backlog (F93).")
  }

  // M2 verification (docs/IMPLEMENTATION-PLAN.md): many aggregates, a tenth of whose events-based listener fails for a
  // while and recovers within its retries; afterwards every event is projected, the bus waits for nothing, the outbox is
  // empty, and the heap stays flat, also over restarts of the system (R4). Subscriptions are kept in the database.
  private def deliverySoak(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    val failUntil = new AtomicLong(0L)
    val failing = (id: AggregateId) => id.asLong % 10 == 0 && System.nanoTime() < failUntil.get
    val system = new BenchSystem("deliverysoak", stores, projections = true, failing = failing)
    val counters = parallel(config.workers)(_ => (1 to config.soakAggregates / config.workers).map(_ => created(system)))
    val aggregates = counters.map(_.size).sum
    awaitUntil(5.minutes)(rows(system.progressTable) >= aggregates)
    val heapStart = Heap.usedAfterGc()

    failUntil.set(System.nanoTime() + config.soakFailingSeconds.seconds.toNanos)
    val started = System.nanoTime()
    parallel(config.workers)(w => (1 to config.soakEventsPerAggregate).foreach(_ => counters(w).foreach(id => send(system.counters, Increment(userId, id, note)))))
    val loadNanos = System.nanoTime() - started
    val events = aggregates.toLong * config.soakEventsPerAggregate
    val caughtUp = awaitUntil(20.minutes)(system.projectedIncrements() >= events)
    val catchUpNanos = System.nanoTime() - started
    awaitUntil(60.seconds)(system.deliveryStatus().waiting == 0 && rows("events_to_publish") == 0)
    val status = system.deliveryStatus()
    val outbox = rows("events_to_publish")
    val failures = rows("subscription_failures")
    val heapAfterLoad = Heap.usedAfterGc()
    Thread.sleep(20000)
    val heapIdle = Heap.usedAfterGc()
    system.shutdown()

    val heapAfterRestarts = (1 to config.restartCycles).map { cycle =>
      val again = new BenchSystem("deliverysoak", stores, projections = true)
      parallel(config.workers)(w => (1 to 10).foreach(_ => send(again.counters, Increment(userId, counters(w).head, note))))
      awaitUntil(60.seconds)(again.projectedIncrements() >= events + cycle * config.workers * 10L)
      again.shutdown()
      Heap.mb(Heap.usedAfterGc())
    }

    report.section("Delivery soak (M2)", Seq("Measure", "Value"), Seq(
      Seq("load", s"$aggregates counters x ${config.soakEventsPerAggregate} increments = $events events from ${config.workers} callers; " +
        s"the events-based listener fails on every tenth counter for the first ${config.soakFailingSeconds} s"),
      Seq("command throughput", f"${events / seconds(loadNanos)}%.0f commands/s"),
      Seq("every event projected", caughtUp.map(_ => millis(catchUpNanos) + " after the load started").getOrElse("not within 20 minutes")),
      Seq("bus deliveries waiting / undelivered afterwards", s"${status.waiting} / ${status.undelivered.size}"),
      Seq("outbox rows afterwards", outbox.toString),
      Seq("recorded subscription failures", failures.toString + " (the failures lasted less than the retries)"),
      Seq("heap after GC: before / after the load / after 20 s idle", s"${Heap.mb(heapStart)} / ${Heap.mb(heapAfterLoad)} / ${Heap.mb(heapIdle)}"),
      Seq(s"heap after GC after each of ${config.restartCycles} restarts", heapAfterRestarts.mkString(", "))),
      "Subscriptions in the database, as in every scenario since M4 (F3), with F29's bounded cache of 10 000 aggregates.")
  }

  // ---- helpers ----

  /** Stops a system once every subscriber has taken its events, so a later scenario's outbox poller finds nothing of it
    * to re-publish. */
  private def shutdownDelivered(system: BenchSystem): Unit = {
    awaitUntil(20.minutes)(rows("events_to_publish") == 0)
    system.shutdown()
  }

  /** Writes an aggregate's history straight to the event store, as already published: each batch removes its outbox rows in
    * its own transaction, so no outbox scan starts an actor for the aggregate while it is being written. */
  // ---- high volume and load (docs/SCALING.md) ----

  /** `burstCommands` commands sent at once, without waiting for answers, as that many clients would: on as many new
    * aggregates, on those aggregates again, and on one aggregate in concurrent and in serial mode. */
  private def burst(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    val n = config.burstCommands
    val plain = new BenchSystem("burst", stores, projections = false)
    val made = new ConcurrentLinkedQueue[AggregateId]()
    val onNew = sendAtOnce(n, s"$n new aggregates (FirstCommand)")(_ => (plain.counters, CreateCounter(userId))) {
      case SuccessResponse(id, _) => made.add(id)
      case _ => ()
    }
    val counters = made.asScala.toVector
    val onExisting = sendAtOnce(counters.size, s"${counters.size} existing aggregates, one command each")(i => (plain.counters, Increment(userId, counters(i), note)))(_ => ())
    val onOne = sendAtOnce(n, "one aggregate, concurrent mode (F99)")(_ => (plain.counters, Increment(userId, counters.head, note)))(_ => ())
    plain.shutdown()
    val serial = new BenchSystem("burst-serial", stores, projections = false, context = new SerialCounterContext)
    val hot = created(serial)
    val onOneSerial = sendAtOnce(n, "one aggregate, serial mode (R8, at most 1 000 waiting)")(_ => (serial.counters, Increment(userId, hot, note)))(_ => ())
    serial.shutdown()
    report.section(s"$n commands at once", Seq("Target", "Outcomes", "All answered after", "Throughput", "Latency p50 / p95 / p99 / max", "Heap before / peak"),
      Seq(onNew, onExisting, onOne, onOneSerial),
      s"Every command is sent at once, with no client waiting for an answer before the next; no subscribers. The command timeout is 60 s; " +
        s"the blocking dispatcher has 32 threads and the JDBC pool ${BenchDatabase.poolSize} connections.")
  }

  private def sendAtOnce(count: Int, target: String)(command: Int => (ActorRef, AnyRef))(onAnswer: CustomCommandResponse[_] => Unit): Seq[String] = {
    val latencies = new Latencies
    val outcomes = new Outcomes
    val heapBefore = Heap.usedAfterGc()
    Heap.resetPeak()
    val answered = new CountDownLatch(count)
    val started = System.nanoTime()
    (0 until count).foreach { i =>
      val (bus, message) = command(i)
      val sent = System.nanoTime()
      (bus ? message)(askTimeout).onComplete { result =>
        latencies.record(System.nanoTime() - sent)
        result match {
          case Success(response: CustomCommandResponse[_]) =>
            outcomes.add(response)
            onAnswer(response)
          case Success(other) => outcomes.addName(other.getClass.getSimpleName)
          case Failure(e) => outcomes.addName(e.getClass.getSimpleName)
        }
        answered.countDown()
      }(ExecutionContext.global)
    }
    answered.await(10, TimeUnit.MINUTES)
    val nanos = System.nanoTime() - started
    Seq(target, outcomes.summary, millis(nanos), f"${count / seconds(nanos)}%.0f commands/s", latencySummary(latencies), s"${Heap.mb(heapBefore)} / ${Heap.mb(Heap.peak())}")
  }

  /** One aggregate with `longAggregateEvents` events: its restore, a command on it, every event in one answer, its
    * snapshot, and the size of the messages that would carry it between nodes (Artery's frame is 256 KiB by default). */
  private def longAggregate(stores: BenchStores, config: Config, report: Report): Unit = {
    val note = "n" * config.noteSize
    val size = config.longAggregateEvents
    val system = new BenchSystem("long", stores, projections = false, context = new SnapshottingCounterContext)
    val id = AggregateId(3100000000L)
    val writeStarted = System.nanoTime()
    writeHistory(stores, id, size, note)
    val writeNanos = System.nanoTime() - writeStarted

    val heapBefore = Heap.usedAfterGc()
    Heap.resetPeak()
    val restoreStarted = System.nanoTime()
    val restored = Try(Await.result((system.counters ? GetAggregate(id))(Timeout(10.minutes)), 11.minutes).asInstanceOf[Try[Aggregate[Counter]]].get)
    val restoreNanos = System.nanoTime() - restoreStarted
    val restorePeak = Heap.peak()

    val commandStarted = System.nanoTime()
    val answer = send(system.counters, Increment(userId, id, note))
    val commandNanos = System.nanoTime() - commandStarted

    Heap.resetPeak()
    val eventsStarted = System.nanoTime()
    val events = Try(Await.result((system.counters ? GetEventsForAggregate(id))(Timeout(10.minutes)), 11.minutes).asInstanceOf[Try[List[EventInfo[Counter]]]].get)
    val eventsNanos = System.nanoTime() - eventsStarted
    val eventsPeak = Heap.peak()

    val serializer = new ClusterSerializer(system.system.asInstanceOf[ExtendedActorSystem])
    // Its size as written, not what goes out: a message over the limit goes out as a marker (F121).
    def kib(message: AnyRef): String = Try(serializer.sizeOf(message)).map { bytes =>
      if (bytes < 10240) s"$bytes bytes" else f"${bytes / 1024.0}%.0f KiB"
    }.getOrElse("not serializable")
    val all = events.getOrElse(Nil)
    val counterType = AggregateType.of[Counter]

    system.counters ! PassivateAggregate(id)
    awaitUntil(1.minute)(DB.readOnly { implicit session => sql"SELECT count(*) FROM snapshots WHERE aggregate_id = ${id.asLong}".map(_.int(1)).single().get } == 1)
    val snapshotStarted = System.nanoTime()
    val again = Try(Await.result((system.counters ? GetAggregate(id))(Timeout(1.minute)), 2.minutes).asInstanceOf[Try[Aggregate[Counter]]].get)
    val snapshotNanos = System.nanoTime() - snapshotStarted
    system.shutdown()

    val (tableBytes, rowCount) = DB.readOnly { implicit session =>
      sql"SELECT pg_total_relation_size('events'), (SELECT count(*) FROM events)".map(rs => (rs.long(1), rs.long(2))).single().get
    }
    report.section(s"An aggregate with $size events", Seq("Measure", "Value"), Seq(
      Seq("history written directly through the event store", s"${millis(writeNanos)} (${f"${size / seconds(writeNanos)}%.0f"} events/s)"),
      Seq("restore by a new owner, every event", s"${millis(restoreNanos)}; ${restored.map(a => "version " + a.version.asInt).getOrElse("failed")}; heap ${Heap.mb(heapBefore)} / ${Heap.mb(restorePeak)}"),
      Seq("a command on it after the restore", s"${millis(commandNanos)}: ${answer.getClass.getSimpleName}"),
      Seq("every event in one answer (GetEventsForAggregate)", s"${millis(eventsNanos)}; ${all.size} events; heap peak ${Heap.mb(eventsPeak)}"),
      Seq("that answer, serialized for another node", kib(Success(all))),
      Seq("a re-publication part of 1 000 events, serialized", kib(IdentifiableEvents[Counter](counterType, id, all.take(1000)))),
      Seq("one event's delivery, serialized", kib(IdentifiableEvents[Counter](counterType, id, all.take(1)))),
      Seq("restore from its snapshot (D30)", s"${millis(snapshotNanos)}; ${again.map(a => "version " + a.version.asInt).getOrElse("failed")}"),
      Seq("events table with its indexes, per event", f"${tableBytes.toDouble / rowCount}%.0f bytes ($rowCount events, ${tableBytes / 1024 / 1024} MB)")),
      s"Events carry a ${config.noteSize}-character note. The event store of the bench has no limit of events per aggregate; the library's default is 10 000.")
  }

  /** Commands that carry a document of `largeSize` characters each, stored in one event: one after another on one
    * aggregate, then `largeCommands` at once on as many aggregates, with the two projections taking them; then that
    * aggregate's restore, every event in one answer, the events table per event, and one event's delivery between nodes. */
  private def large(stores: BenchStores, config: Config, report: Report): Unit = {
    val size = config.largeSize
    val n = config.largeCommands
    val random = new Random(42)
    val letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
    // Random letters, which compress little, as an uploaded file encoded as text does.
    def document(): String = {
      val chars = new Array[Char](size)
      var i = 0
      while (i < size) {
        chars(i) = letters.charAt(random.nextInt(letters.length))
        i += 1
      }
      new String(chars)
    }
    def eventsTableBytes(): Long = DB.readOnly { implicit session => sql"SELECT pg_total_relation_size('events')".map(_.long(1)).single().get }
    def mb(bytes: Double): String = f"${bytes / 1024 / 1024}%.1f MB"

    val system = new BenchSystem("large", stores, projections = true)
    val id = created(system)
    val tableBefore = eventsTableBytes()
    val oneByOne = new Latencies
    val outcomes = new Outcomes
    val heapBefore = Heap.usedAfterGc()
    Heap.resetPeak()
    val oneByOneStarted = System.nanoTime()
    (1 to n).foreach { _ =>
      val command = AttachDocument(userId, id, document())
      val sent = System.nanoTime()
      outcomes.add(send(system.counters, command))
      oneByOne.record(System.nanoTime() - sent)
    }
    val oneByOneNanos = System.nanoTime() - oneByOneStarted
    val oneByOnePeak = Heap.peak()
    val tablePerEvent = (eventsTableBytes() - tableBefore).toDouble / n
    val oneByOneDelivered = awaitUntil(5.minutes)(system.deliveryStatus().waiting == 0)

    val others = (1 to n).map(_ => created(system)).toVector
    val documents = others.map(_ => document())
    val atOnce = sendAtOnce(n, "at once")(i => (system.counters, AttachDocument(userId, others(i), documents(i))))(_ => ())
    val atOnceDelivered = awaitUntil(5.minutes)(system.deliveryStatus().waiting == 0)

    system.counters ! PassivateAggregate(id)
    Thread.sleep(1000)
    val restoreHeapBefore = Heap.usedAfterGc()
    Heap.resetPeak()
    val restoreStarted = System.nanoTime()
    val restored = Try(Await.result((system.counters ? GetAggregate(id))(Timeout(5.minutes)), 6.minutes).asInstanceOf[Try[Aggregate[Counter]]].get)
    val restoreNanos = System.nanoTime() - restoreStarted
    val restorePeak = Heap.peak()

    Heap.resetPeak()
    val eventsStarted = System.nanoTime()
    val events = Try(Await.result((system.counters ? GetEventsForAggregate(id))(Timeout(5.minutes)), 6.minutes).asInstanceOf[Try[List[EventInfo[Counter]]]].get)
    val eventsNanos = System.nanoTime() - eventsStarted
    val eventsPeak = Heap.peak()

    val sizes = MessageSize(system.system)
    val delivery = events.toOption.flatMap(all => Try(sizes.of(IdentifiableEvents[Counter](AggregateType.of[Counter], id, all.takeRight(1)))).toOption)
    system.shutdown()

    report.section(s"Commands and events of $size characters", Seq("Measure", "Value"), Seq(
      Seq(s"$n commands one after another, on one aggregate", s"${outcomes.summary}; latency p50 / max " +
        f"${oneByOne.percentileMillis(50)}%.0f / ${oneByOne.percentileMillis(100)}%.0f ms; " +
        f"${n.toDouble * size / 1024 / 1024 / seconds(oneByOneNanos)}%.1f MB/s of documents; heap ${Heap.mb(heapBefore)} / ${Heap.mb(oneByOnePeak)}"),
      Seq("every delivery answered (two projections), after the last command", oneByOneDelivered.map(millis).getOrElse("not within 5 minutes")),
      Seq(s"$n commands at once, each on its own aggregate", s"${atOnce(1)}; last answer after ${atOnce(2)}; latency p50 / p95 / p99 / max ${atOnce(4)}; " +
        s"heap ${atOnce(5)} (the documents were made before)"),
      Seq("every delivery answered (two projections), after the last answer", atOnceDelivered.map(millis).getOrElse("not within 5 minutes")),
      Seq("events table with its indexes and TOAST, per event", mb(tablePerEvent)),
      Seq(s"restore by a new owner of the aggregate of $n such events", s"${millis(restoreNanos)}; " +
        s"${restored.map(a => "version " + a.version.asInt).getOrElse("failed")}; heap ${Heap.mb(restoreHeapBefore)} / ${Heap.mb(restorePeak)}"),
      Seq("every event in one answer (GetEventsForAggregate)", s"${millis(eventsNanos)}; ${events.map(all => s"${all.size} events").getOrElse("failed")}; heap peak ${Heap.mb(eventsPeak)}"),
      Seq("one event's delivery, serialized for another node", delivery.map(bytes => mb(bytes) + s", against a limit of ${sizes.limit / 1024} KiB").getOrElse("not measured"))),
      s"Each command carries a document of $size random letters and digits, stored in one event (the event store allows such events " +
        "for this class; the library's default is 100 000 characters).")
  }

  /** Command handlers that take `heavyMillis`, standing in for minutes: more at once than Pekko's default dispatcher has
    * threads, holding their threads or running on a pool of their own, with a light command on another aggregate
    * meanwhile; one on an aggregate that light commands change while it runs; one longer than its timeout. */
  private def heavy(stores: BenchStores, config: Config, report: Report): Unit = {
    val heavyMillis = config.heavyMillis.toLong
    val system = new BenchSystem("heavy", stores, projections = false)
    val threads = defaultDispatcherThreads(system.system)
    val handlerThreads = system.system.settings.config.getInt("reactivecqrs.handler-dispatcher.thread-pool-executor.fixed-pool-size")
    val count = handlerThreads + 4

    def timeOf(work: => Any): Long = {
      val started = System.nanoTime()
      work
      System.nanoTime() - started
    }

    // Heavy commands on as many aggregates, sent at once; half a second later a light command on another aggregate.
    def wave(async: Boolean): Seq[String] = {
      val ids = (1 to count).map(_ => created(system))
      val other = created(system)
      val answered = new CountDownLatch(count)
      val outcomes = new Outcomes
      val last = new AtomicLong()
      val started = System.nanoTime()
      ids.foreach { id =>
        (system.counters ? HeavyIncrement(userId, id, heavyMillis, async))(Timeout(5.minutes)).onComplete { result =>
          result match {
            case Success(response: CustomCommandResponse[_]) => outcomes.add(response)
            case Success(other) => outcomes.addName(other.getClass.getSimpleName)
            case Failure(e) => outcomes.addName(e.getClass.getSimpleName)
          }
          last.accumulateAndGet(System.nanoTime() - started, (a, b) => math.max(a, b))
          answered.countDown()
        }(ExecutionContext.global)
      }
      Thread.sleep(500)
      val busNanos = timeOf(system.deliveryStatus())
      val lightNanos = timeOf(send(system.counters, Increment(userId, other, "light")))
      answered.await(5, TimeUnit.MINUTES)
      Seq(s"$count at once, " + (if (async) "each on a pool of the application's own (`AsyncCommandResult`)" else "each holding its thread"),
        s"${outcomes.summary}; the last answered after ${millis(last.get)}; meanwhile the event bus answered its status after ${millis(busNanos)}, " +
          s"and a light command on another aggregate after ${millis(lightNanos)}")
    }

    // A heavy command, its work on its own pool, on an aggregate that light commands change while it runs.
    def contended(): Seq[String] = {
      val id = created(system)
      val started = System.nanoTime()
      val heavyAnswer = (system.counters ? HeavyIncrement(userId, id, heavyMillis, async = true))(Timeout(5.minutes))
      val lights = new Latencies
      val lightOutcomes = new Outcomes
      while (!heavyAnswer.isCompleted && System.nanoTime() - started < 4 * heavyMillis * 1000000L) {
        val sent = System.nanoTime()
        lightOutcomes.add(send(system.counters, Increment(userId, id, "light")))
        lights.record(System.nanoTime() - sent)
        Thread.sleep(200)
      }
      val heavyOutcome = Try(Await.result(heavyAnswer, 5.minutes)).map(_.getClass.getSimpleName).getOrElse("no answer")
      Seq("one on an aggregate that light commands change while it runs (concurrent mode)",
        s"$heavyOutcome after ${millis(System.nanoTime() - started)}; light commands meanwhile: ${lightOutcomes.summary}, latency p50 / max " +
          f"${lights.percentileMillis(50)}%.0f / ${lights.percentileMillis(100)}%.0f ms")
    }

    // One longer than its context's timeout: answered at the timeout, and its events never stored afterwards (R5).
    def timedOut(): Seq[String] = {
      val timed = new BenchSystem("heavy-timed", stores, projections = false, context = new TimedCounterContext((heavyMillis / 2).millis))
      val id = created(timed)
      var answer: CustomCommandResponse[_] = null
      val answeredAfter = timeOf { answer = send(timed.counters, HeavyIncrement(userId, id, heavyMillis, async = true)) }
      Thread.sleep(heavyMillis) // its handler ends meanwhile
      val version = Try(Await.result((timed.counters ? GetAggregate(id))(Timeout(1.minute)), 2.minutes).asInstanceOf[Try[Aggregate[Counter]]].get.version.asInt)
      timed.shutdown()
      Seq(s"one longer than its timeout (${heavyMillis / 2} ms)", s"${answer.getClass.getSimpleName} after ${millis(answeredAfter)}; " +
        s"the aggregate's version once the handler ended: ${version.map(_.toString).getOrElse("not read")} (1: nothing stored)")
    }

    val rows = Seq(wave(async = false), wave(async = true), contended(), timedOut())
    system.shutdown()
    report.section(s"Command handlers of ${heavyMillis} ms", Seq("Case", "Outcome"), rows,
      s"Each handler takes ${heavyMillis} ms, standing in for one that takes minutes. Pekko's default dispatcher, on which the library " +
        s"runs its buses and projections, has $threads threads here, and command handlers have $handlerThreads of their own (F127); the command timeout " +
        "is 60 s unless said otherwise.")
  }

  // Pekko's own rule for a fork-join dispatcher's size.
  private def defaultDispatcherThreads(system: org.apache.pekko.actor.ActorSystem): Int = {
    val c = system.settings.config.getConfig("pekko.actor.default-dispatcher.fork-join-executor")
    math.min(math.max(math.ceil(Runtime.getRuntime.availableProcessors * c.getDouble("parallelism-factor")).toInt, c.getInt("parallelism-min")),
      c.getInt("parallelism-max"))
  }

  private[bench] def writeHistory(stores: BenchStores, id: AggregateId, events: Int, note: String): Unit = {
    var version = 0
    while (version < events) {
      val batch: Seq[Event[Counter]] = (version until math.min(events, version + 1000)).map(v => if (v == 0) CounterCreated(io.reactivecqrs.api.id.SpaceId(0)) else Incremented(note))
      val expected = AggregateVersion(version)
      stores.eventStore.localTx { session =>
        stores.eventStore.persistEvents(id, NewEvents[Counter](userId, expected, Instant.now, batch))(session).get
        sql"DELETE FROM events_to_publish WHERE aggregate_id = ${id.asLong}".update()(session)
      }
      version += batch.size
    }
  }

  private def created(system: BenchSystem): AggregateId = send(system.counters, CreateCounter(userId)) match {
    case SuccessResponse(id, _) => id
    case other => throw new IllegalStateException("Could not create a counter: " + other)
  }

  private[bench] def send(bus: ActorRef, command: AnyRef): CustomCommandResponse[_] =
    Await.result((bus ? command)(askTimeout), 130.seconds).asInstanceOf[CustomCommandResponse[_]]

  private def awaitProjection(system: BenchSystem, projections: Boolean, increments: Long): Option[Long] =
    if (projections) awaitUntil(120.seconds)(system.projectedIncrements() >= increments) else Some(0L)

  private def rows(table: String): Long = Try(DB.readOnly { implicit session => SQL(s"SELECT count(*) FROM $table").map(_.long(1)).single().get }).getOrElse(0L)

  /** Runs one task per worker on its own thread and returns their results in worker order. */
  private[bench] def parallel[A](workers: Int)(task: Int => A): IndexedSeq[A] = {
    val pool = Executors.newFixedThreadPool(workers)
    try {
      (0 until workers).map(w => pool.submit(new java.util.concurrent.Callable[A] { def call(): A = task(w) })).map(_.get())
    } finally {
      pool.shutdown()
    }
  }

  private[bench] def awaitUntil(timeout: FiniteDuration)(condition: => Boolean): Option[Long] = {
    val started = System.nanoTime()
    val deadline = started + timeout.toNanos
    while (!condition) {
      if (System.nanoTime() > deadline) return None
      Thread.sleep(20)
    }
    Some(System.nanoTime() - started)
  }

  private[bench] def seconds(nanos: Long): Double = nanos / 1e9
  private[bench] def millis(nanos: Long): String = f"${nanos / 1e6}%.0f ms"
  private def latencySummary(l: Latencies): String =
    f"${l.percentileMillis(50)}%.1f / ${l.percentileMillis(95)}%.1f / ${l.percentileMillis(99)}%.1f / ${l.percentileMillis(100)}%.1f ms"

  private[bench] class Outcomes {
    private val counts = new ConcurrentHashMap[String, AtomicLong]()
    def add(response: CustomCommandResponse[_]): Unit = addName(response.getClass.getSimpleName)
    def addName(name: String): Unit = counts.computeIfAbsent(name, _ => new AtomicLong()).incrementAndGet()
    def summary: String = counts.asScala.toSeq.sortBy(_._1).map { case (k, v) => s"$k ${v.get}" }.mkString(", ")
  }

  // ---- report ----

  private[bench] class Report(name: String, config: Config, arguments: Seq[String]) {
    private val parts = ListBuffer[String]()

    def environment(postgresVersion: String): Unit = {
      val runtime = Runtime.getRuntime
      parts += s"# Performance: $name\n\nMeasured on ${LocalDate.now} with `sbt \"bench/run ${(name +: arguments).mkString(" ")}\"` (bench module, docs/IMPLEMENTATION-PLAN.md §7). " +
        "All numbers are measured, in one run of the bench on the machine below; they are a baseline for comparing later runs on the same machine, not absolute figures.\n"
      parts += table(Seq("Environment", "Value"), Seq(
        Seq("commit", sys.props.getOrElse("bench.commit", "unknown")),
        Seq("OS", System.getProperty("os.name") + " " + System.getProperty("os.version") + ", " + System.getProperty("os.arch")),
        Seq("CPU threads", runtime.availableProcessors.toString),
        Seq("JVM", System.getProperty("java.vm.name") + " " + System.getProperty("java.version") + f", max heap ${runtime.maxMemory / 1024.0 / 1024.0}%.0f MB"),
        Seq("PostgreSQL", postgresVersion + ", same machine (" + BenchDatabase.url + ")"),
        Seq("sizes", if (config.scenarios == Set("jsonNames")) s"${config.workers} callers; ${config.jsonRuns} runs of each form; " +
          s"${config.jsonCalls} calls per CPU measure; ${config.jsonCommands} commands; restore of ${config.jsonRestoreEvents} events; " +
          s"rebuild over ${config.jsonRebuildEvents} events; ${config.jsonDocuments} documents" else
          s"${config.workers} callers; ${config.commandsPerWorker} commands each on many aggregates, ${config.contendedCommandsPerWorker} each on one; " +
          s"notes of ${config.noteSize} characters; rebuild data ${config.rebuildAggregates} x ${config.rebuildEventsPerAggregate} events; " +
          s"restore sizes ${config.restoreSizes.mkString(", ")}; soak ${config.soakSeconds} s; " +
          s"delivery soak ${config.soakAggregates} x ${config.soakEventsPerAggregate} events, failing ${config.soakFailingSeconds} s, ${config.restartCycles} restarts; " +
          s"large: ${config.largeCommands} documents of ${config.largeSize} characters; heavy handlers of ${config.heavyMillis} ms")))
    }

    def section(title: String, header: Seq[String], rowsIn: Seq[Seq[String]], note: String): Unit = {
      parts += s"## $title\n\n$note\n\n" + table(header, rowsIn)
      println(s"[bench] $title done")
    }

    private def table(header: Seq[String], rowsIn: Seq[Seq[String]]): String =
      (Seq(header, header.map(_ => "---")) ++ rowsIn).map(_.mkString("| ", " | ", " |")).mkString("\n") + "\n"

    def text: String = parts.mkString("\n")

    def write(): File = {
      val root = new File(sys.props.getOrElse("bench.root", "."))
      val file = new File(new File(root, "docs/perf"), name + ".md")
      file.getParentFile.mkdirs()
      Files.write(file.toPath, text.getBytes(StandardCharsets.UTF_8))
      file
    }
  }
}
