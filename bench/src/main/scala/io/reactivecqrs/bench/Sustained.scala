package io.reactivecqrs.bench

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.commandhandler.AggregateCommandBusActor
import io.reactivecqrs.core.delivery.OutboxPollerActor
import io.reactivecqrs.core.documentstore.{Document, NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.eventbus.EventsBusActor
import io.reactivecqrs.core.projection.{LocalWriteTrace, ProjectionActorOptions, PostgresSubscriptionsState, ProjectionActor}
import io.reactivecqrs.core.rebuild.ProjectionSupervisor.{Builds, GetBuilds, RebuildProjection, RebuildStarted}
import io.reactivecqrs.core.rebuild.{Projections, ProjectionsSettings}
import io.reactivecqrs.core.uid.UidGeneratorActor
import org.apache.pekko.actor.{ActorRef, ActorSystem, Props}
import org.apache.pekko.pattern.ask
import scalikejdbc._

import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.{AtomicInteger, AtomicLongArray}
import java.util.concurrent.locks.LockSupport
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext}
import scala.jdk.CollectionConverters._

/** M1: a fixed rate of commands for minutes, whatever the answers take, with three projections, a stream of queries and
  * one rebuild of a fourth projection in the middle. Run with
  * `bench/runMain io.reactivecqrs.bench.Sustained minutes=10 rate=1000 keys=20000 queries=100 fillfactor=0 rebuild=1`.
  * Four commands of five go to a twentieth of the counters. `fillfactor` above 0 sets it, and an autovacuum scale factor
  * of 0.02, on the tables `subscriptions` and `aggregates` (S1). */
object Sustained {
  private val user = UserId(1)
  private val Remembered = 256 // the last versions of a counter whose send time is kept

  private class Sent(keys: Int) {
    private val times = Array.fill(keys)(new AtomicLongArray(Remembered))
    def at(key: Int, value: Long): Long = times(key).get((value % Remembered).toInt)
    def set(key: Int, value: Long, nanos: Long): Unit = times(key).set((value % Remembered).toInt, nanos)
  }

  private class Fresh { @volatile var samples = new Latencies }

  private case class GetCounter(id: AggregateId) extends io.reactivecqrs.core.projection.LocalQueryTrace {
    var started, acquired, read, replying = 0L
    var earlierQueries, earlierFlushes, earlierOther = 0L

    def lookup(store: PostgresDocumentStore[Counter]): Option[Document[Counter]] = {
      started = System.nanoTime()
      // Same read-only boundary as PostgresDocumentStore.inSession on a cache miss.
      val result = DB.readOnly { implicit session =>
        acquired = System.nanoTime()
        val doc = store.getDocument(id.asLong)
        read = System.nanoTime()
        doc
      }
      replying = System.nanoTime()
      result
    }
  }

  // Attribute the mailbox interval to earlier actor turns without logging every delivery.
  // Elapsed handler time includes blocking I/O and pauses. The residual is an upper
  // bound on scheduling time, including time outside receive and any overwritten turns.
  private abstract class TimedProjection(options: ProjectionActorOptions = ProjectionActorOptions.DEFAULT) extends ProjectionActor(options) {
    override def receive: Receive = {
      val base = super.receive
      if (!sys.props.contains("bench.queryTrace")) base else new Receive {
        private val size = 8192
        private val starts, ends = new Array[Long](size)
        private val kinds = new Array[Class[_]](size)
        private var next = 0
        override def isDefinedAt(message: Any): Boolean = base.isDefinedAt(message)
        override def apply(message: Any): Unit = {
          val from = System.nanoTime()
          message match {
            case q: GetCounter =>
              var i = (next + size - 1) % size
              while (ends(i) > q.forwardedAt && kinds(i) != null && i != next) {
                val elapsed = ends(i) - math.max(starts(i), q.forwardedAt)
                if (kinds(i) == classOf[GetCounter]) q.earlierQueries += elapsed
                else if (kinds(i).getName.endsWith("$FlushGroup$")) q.earlierFlushes += elapsed
                else q.earlierOther += elapsed
                i = (i + size - 1) % size
              }
            case _ =>
          }
          try base(message) finally {
            starts(next) = from
            ends(next) = System.nanoTime()
            kinds(next) = message.getClass
            next = (next + 1) % size
          }
        }
      }
    }
  }

  private abstract class Measured(name: String, val subscriptionsState: PostgresSubscriptionsState, store: PostgresDocumentStore[Counter],
                                  keyOf: AggregateId => Int, sent: Sent, fresh: Fresh) extends TimedProjection {
    override protected val projectionName: String = name
    override protected def receiveQuery: Receive = { case q: GetCounter => sender() ! q.lookup(store) }
    private val last = scala.collection.mutable.Map.empty[AggregateId, Long]

    protected def applied(id: AggregateId, value: Long): Unit = afterCommit {
      val now = System.nanoTime()
      (last.getOrElse(id, 0L) + 1 to value).foreach(v => fresh.samples.record(now - sent.at(keyOf(id), v)))
      last(id) = value
    }
  }

  private class StateListener(name: String, subs: PostgresSubscriptionsState, store: PostgresDocumentStore[Counter], keyOf: AggregateId => Int, sent: Sent, fresh: Fresh)
    extends Measured(name, subs, store, keyOf, sent, fresh) {
    protected val listeners = List(AggregateListener[Counter] { (id, _, created, root) => implicit session =>
      if (created) store.insertDocument(0, id.asLong, root.get) else store.overwriteDocument(id.asLong, root.get)
      applied(id, root.get.value)
    })
  }

  private class EventListener(name: String, subs: PostgresSubscriptionsState, store: PostgresDocumentStore[Counter], keyOf: AggregateId => Int, sent: Sent, fresh: Fresh)
    extends Measured(name, subs, store, keyOf, sent, fresh) {
    protected val listeners = List(EventsListener[Counter] { (id, events) => implicit session =>
      val added = events.count(_.event.isInstanceOf[Incremented])
      if (events.head.version.asInt == 1) store.insertDocument(0, id.asLong, Counter(added.toLong))
      else store.updateExistingDocument(id.asLong, d => Document(Counter(d.document.value + added)))
      applied(id, events.last.version.asInt - 1L)
    })
  }

  private class ViewListener(name: String, subs: PostgresSubscriptionsState, store: PostgresDocumentStore[Counter], keyOf: AggregateId => Int, sent: Sent, fresh: Fresh)
    extends Measured(name, subs, store, keyOf, sent, fresh) {
    protected val listeners = List(AggregateWithEventsListener[Counter] { (id, _, root, events) => implicit session =>
      if (events.head.version.asInt == 1) store.insertDocument(0, id.asLong, root.get) else store.overwriteDocument(id.asLong, root.get)
      applied(id, root.get.value)
    })
  }

  /** Rebuilt in the middle. One quarter of the queries can probe its serving instance. */
  private class Rebuilt(name: String, val subscriptionsState: PostgresSubscriptionsState, store: PostgresDocumentStore[Counter], cap: Int)
      extends TimedProjection(ProjectionActorOptions.DEFAULT.copy(maxBatchesPerTransaction = cap)) {
    private val tracing = sys.props.contains("bench.transactionTrace")
    private var current: LocalWriteTrace = _
    override private[reactivecqrs] def newWriteTrace(): LocalWriteTrace = {
      if (tracing) current = TransactionTrace.begin()
      current
    }
    override protected val projectionName: String = name
    override protected def receiveQuery: Receive = { case q: GetCounter => sender() ! q.lookup(store) }
    protected val listeners = List(EventsListener[Counter] { (id, events) => implicit session =>
      val start = if (current == null) 0L else System.nanoTime()
      var modified = start
      store.updateDocument(0, id.asLong, d => {
        if (current != null) modified = System.nanoTime()
        Document(Counter(d.map(_.document.value).getOrElse(0L) + events.size))
      })
      if (current != null) {
        current.read += modified - start
        current.write += System.nanoTime() - modified
      }
    })
  }

  private case class Tables(wal: Long, updates: Map[String, Long], hot: Map[String, Long], bytes: Map[String, Long], vacuums: Map[String, Long])
  private val hotTables = Seq("subscriptions", "aggregates")

  private def tables(): Tables = DB.readOnly { implicit session =>
    sql"SELECT pg_stat_force_next_flush()::text".map(_.stringOpt(1)).single()
    val rows = SQL("SELECT relname, n_tup_upd, n_tup_hot_upd, pg_total_relation_size(relid), autovacuum_count FROM pg_stat_user_tables " +
      "WHERE schemaname = current_schema() AND relname IN ('subscriptions', 'aggregates')")
      .map(rs => (rs.string(1), rs.long(2), rs.long(3), rs.long(4), rs.long(5))).list()
    Tables(sql"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')".map(_.long(1)).single().get,
      rows.map(r => r._1 -> r._2).toMap, rows.map(r => r._1 -> r._3).toMap, rows.map(r => r._1 -> r._4).toMap, rows.map(r => r._1 -> r._5).toMap)
  }

  private def gcMillis(): Long = ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getCollectionTime).sum

  def main(args: Array[String]): Unit = {
    java.util.Locale.setDefault(java.util.Locale.ROOT)
    val named = args.map(_.split('=')).collect { case Array(k, v) => k -> v.toInt }.toMap
    val unknown = named.keySet -- Set("minutes", "rate", "keys", "queries", "fillfactor", "rebuild", "probe", "offset", "readers", "cap", "page", "inflight")
    require(unknown.isEmpty, "Unknown: " + unknown.mkString(", "))
    val minutes = named.getOrElse("minutes", 10)
    val rate = named.getOrElse("rate", 1000)
    val keys = named.getOrElse("keys", 20000)
    val queries = named.getOrElse("queries", 100)
    require(minutes > 0 && keys > 0 && rate > 0 && queries >= 0 && queries <= rate)
    val fillfactor = named.getOrElse("fillfactor", 0)
    val rebuildAt = if (named.getOrElse("rebuild", 1) == 1) Some(minutes / 2) else None
    val offset = named.getOrElse("offset", 0)
    require(offset >= 0 && offset < 60)

    val defaults = io.reactivecqrs.core.rebuild.ProjectionBuilder.BuilderSettings()
    val readers = named.getOrElse("readers", defaults.restoreThreads)
    val page = named.getOrElse("page", defaults.pageSize)
    val inflight = named.getOrElse("inflight", defaults.chunksInFlight)
    require(page > 0 && inflight > 0)
    val cap = named.getOrElse("cap", ProjectionActorOptions.DEFAULT.maxBatchesPerTransaction)
    require(cap > 0)
    require(readers > 0)
    BenchDatabase.init()
    val system = ActorSystem("sustained")
    try {
      val stores = new BenchStores
      val subs = new PostgresSubscriptionsState(stores.typesNamesState).initSchema()
      if (fillfactor > 0) hotTables.foreach(table => DB.autoCommit { implicit session =>
        SQL(s"ALTER TABLE $table SET (fillfactor = $fillfactor, autovacuum_vacuum_scale_factor = 0.02)").execute()
      })
      val keyOf = new java.util.concurrent.ConcurrentHashMap[AggregateId, Integer]()
      val sent = new Sent(keys)
      val fresh = Seq("state", "events", "view").map(_ -> new Fresh)
      val context = new CounterContext
      val runtime = new Projections(system, ProjectionsSettings(stores.eventStore, subs, stores.registry, Seq(context),
        builder = defaults.copy(restoreThreads = readers, pageSize = page, chunksInFlight = inflight)))
      def store(table: String) = new PostgresDocumentStore[Counter](table, stores.mpjsons, new NoopDocumentStoreCache)
      val measured: Seq[ActorRef] = fresh.map { case (name, samples) =>
        runtime.start[Measured]("s" + name, 1, name) { build =>
          val docs = store(build.documentStore("s" + name))
          name match {
            case "state" => new StateListener("s" + name, subs, docs, keyOf.get(_).intValue, sent, samples)
            case "events" => new EventListener("s" + name, subs, docs, keyOf.get(_).intValue, sent, samples)
            case _ => new ViewListener("s" + name, subs, docs, keyOf.get(_).intValue, sent, samples)
          }
        }
      }
      val rebuilt = runtime.start[Rebuilt]("srebuilt", 1, "rebuilt")(build => new Rebuilt("srebuilt", subs, store(build.documentStore("srebuilt")), cap))
      val bus = system.actorOf(Props(new EventsBusActor()))
      val uids = system.actorOf(Props(new UidGeneratorActor(stores.aggregatesUids, stores.commandsUids, stores.sagasUids)))
      val commands = system.actorOf(AggregateCommandBusActor(context, uids, stores.eventStore, stores.commandResponseState, bus))
      bus ! EventsBusActor.RegisterSubscribers(measured :+ rebuilt)
      system.actorOf(Props(new OutboxPollerActor(stores.eventStore, bus)))

      def builds(ref: ActorRef): Builds = Await.result(ask(ref, GetBuilds)(60.seconds), 60.seconds).asInstanceOf[Builds]
      def built(ref: ActorRef): Boolean = { val b = builds(ref); b.active.isDefined && b.building.isEmpty }
      require(Baseline.awaitUntil(60.seconds)((measured :+ rebuilt).forall(built)).isDefined, "not built")
      val nextKey = new AtomicInteger()
      val ids = Baseline.parallel(8) { _ =>
        Iterator.continually(nextKey.getAndIncrement()).takeWhile(_ < keys).map { key =>
          val id = Baseline.send(commands, CreateCounter(user)).asInstanceOf[SuccessResponse].aggregateId
          keyOf.put(id, key)
          key -> id
        }.toVector
      }.flatten.sortBy(_._1).map(_._2)
      def waiting(): Long = DB.readOnly { implicit s => sql"SELECT count(*) FROM events_to_publish".map(_.long(1)).single().get }
      require(Baseline.awaitUntil(5.minutes)(waiting() == 0).isDefined, "the counters' creation was not delivered")

      val random = new scala.util.Random(1)
      val hotKeys = math.max(keys / 20, 1)
      val values = new Array[Long](keys)
      val note = "n" * 200
      val failures = new AtomicInteger()
      @volatile var commandsMs, queriesMs, late = new Latencies
      var rebuild = Option.empty[scala.concurrent.Future[Double]]
      val queryTargets = if (named.getOrElse("probe", 0) == 1) measured :+ rebuilt else measured
      class Phase(val label: String) {
        val commands, queries, replacementQueries = new Latencies
        def report(): Unit = println(f"PHASE $label commands=${commands.count} cmd99=${commands.percentileMillis(99)}%.2f " +
          f"queries=${queries.count} query99=${queries.percentileMillis(99)}%.2f " +
          f"replacementQueries=${replacementQueries.count} replacement99=${replacementQueries.percentileMillis(99)}%.2f")
      }
      val normal = new Phase("normal")
      val building = new Phase("building")
      val retiring = new Phase("retiring")
      @volatile var phase = normal
      val before = tables()
      println(s"SUSTAINED minutes=$minutes rate=$rate keys=$keys queries=$queries fillfactor=$fillfactor rebuild=${rebuildAt.isDefined} readers=$readers cap=$cap page=$page inflight=$inflight " +
        s"serialFirst=${system.settings.config.getBoolean("reactivecqrs.rebuild.serial-first-page")} " +
        s"ramp=${system.settings.config.getBoolean("reactivecqrs.rebuild.ramp-readers")}")
      val start = System.nanoTime()
      val transactions = sys.props.get("bench.transactionTrace").map { path =>
        val trace = new TransactionTrace(start)
        io.reactivecqrs.core.metrics.ReactiveMetrics(system).use(trace)
        path -> trace
      }
      val traces = sys.props.get("bench.queryTrace").map(_ => new java.util.concurrent.ConcurrentLinkedQueue[Array[Long]]())
      var sentCount = 0L
      val perMinute = (0 until minutes).map { minute =>
        val gc = gcMillis()
        def beginRebuild(): Unit = {
          val old = builds(rebuilt).active.get.number
          phase = building
          val asked = System.nanoTime()
          val accepted = ask(rebuilt, RebuildProjection)(60.seconds).mapTo[RebuildStarted]
          rebuild = Some(accepted.map { started =>
            require(Baseline.awaitUntil(10.minutes)(builds(rebuilt).active.exists(_.number == started.build)).isDefined,
              "Replacement did not become active")
            val seconds = (System.nanoTime() - asked) / 1e9
            phase = retiring
            require(Baseline.awaitUntil(5.minutes)(!stores.registry.builds("srebuilt").exists(_.number == old)).isDefined,
              "Old build still registered")
            phase = normal
            seconds
          }(io.reactivecqrs.core.util.BlockingDispatcher(system)))
        }
        val every = rate / math.max(queries, 1)
        for (tick <- 0 until rate * 60) {
          if (tick == offset * rate && rebuildAt.contains(minute)) beginRebuild()
          val due = start + sentCount * 1000000000L / rate
          while (System.nanoTime() < due) LockSupport.parkNanos(due - System.nanoTime())
          val now = System.nanoTime()
          val atSend = phase
          late.record(now - due)
          val key = if (random.nextInt(5) < 4) random.nextInt(hotKeys) else random.nextInt(keys)
          values(key) += 1
          sent.set(key, values(key), now)
          ask(commands, Increment(user, ids(key), note))(60.seconds).onComplete { answer =>
            val elapsed = System.nanoTime() - now
            commandsMs.record(elapsed)
            atSend.commands.record(elapsed)
            if (!answer.toOption.exists(_.isInstanceOf[SuccessResponse])) failures.incrementAndGet()
          }(ExecutionContext.parasitic)
          if (queries > 0 && sentCount % every == 0) {
            val target = queryTargets((sentCount / every % queryTargets.size).toInt)
            val q = GetCounter(ids(random.nextInt(keys)))
            val sentAt = System.nanoTime()
            ask(target, q)(60.seconds).onComplete { answer =>
              val end = System.nanoTime()
              val elapsed = end - now
              traces.foreach(_.add(Array(now - start, queryTargets.indexOf(target).toLong, if (atSend == building) 1L else if (atSend == retiring) 2L else 0L,
                sentAt - now, q.forwardedAt - sentAt, q.dequeuedAt - q.forwardedAt, q.started - q.dequeuedAt,
                q.acquired - q.started, q.read - q.acquired, q.replying - q.read, end - q.replying, elapsed,
                q.earlierQueries, q.earlierFlushes, q.earlierOther)))
              queriesMs.record(elapsed)
              atSend.queries.record(elapsed)
              if (target == rebuilt) atSend.replacementQueries.record(elapsed)
              if (!answer.toOption.exists { case Some(_: Document[_]) => true; case _ => false }) failures.incrementAndGet()
            }(ExecutionContext.parasitic)
          }
          sentCount += 1
        }
        val row = Seq(commandsMs.percentileMillis(95), commandsMs.percentileMillis(99)) ++ fresh.map(_._2.samples.percentileMillis(95)) ++
          Seq(queriesMs.percentileMillis(95), late.percentileMillis(99), queriesMs.percentileMillis(99))
        commandsMs = new Latencies; queriesMs = new Latencies; late = new Latencies
        fresh.foreach(_._2.samples = new Latencies)
        println(s"MINUTE $minute " + Seq("cmd95", "cmd99", "state95", "events95", "view95", "query95", "late99", "query99").zip(row)
          .map { case (name, value) => f"$name=$value%.2f" }.mkString(" ") + s" outbox=${waiting()} gc=${gcMillis() - gc}ms")
        row
      }
      val drained = Baseline.awaitUntil(10.minutes)(waiting() == 0)
      require(drained.isDefined, "the outbox did not empty")
      Thread.sleep(2000)
      val after = tables()
      DB.readOnly { implicit session =>
        Seq("sstate", "sevents", "sview").foreach { name =>
          val sum = SQL(s"SELECT sum((document->>'value')::bigint) FROM projection_${name}_v1").map(_.long(1)).single().get
          require(sum == values.sum - failures.get, s"$name holds $sum of ${values.sum}")
        }
      }
      val rebuildEnded = rebuild.map(Await.result(_, 16.minutes))
      val phases = Seq(normal, building, retiring)
      require(Baseline.awaitUntil(65.seconds)(phases.map(_.commands.count.toLong).sum == sentCount &&
        phases.map(_.queries.count.toLong).sum == (if (queries == 0) 0L else (sentCount - 1) / (rate / queries) + 1)).isDefined)
      phases.filter(_.commands.count > 0).foreach(_.report())
      require(failures.get == 0, "A command or query failed")
      transactions.foreach { case (path, trace) => trace.write(path) }
      traces.foreach { rows =>
        require(rows.size == phases.map(_.queries.count).sum)
        scala.util.Using.resource(new java.io.PrintWriter(sys.props("bench.queryTrace"))) { out =>
          out.println("at,target,phase,dispatch,route,mailbox,flush,acquire,read,release,reply,total,priorQueries,priorFlushes,priorOther")
          rows.iterator.asScala.foreach(row => out.println(row.mkString(",")))
          require(!out.checkError(), "Failed to write query trace")
        }
      }
      val activeTable = "projection_srebuilt" + builds(rebuilt).active.get.suffix
      DB.readOnly { implicit session =>
        // This listener counts creation as well as increments.
        val actual = SQL("SELECT id, (document->>'value')::bigint FROM " + activeTable).map(r => r.long(1) -> r.long(2)).list().toMap
        require(actual.size == keys && ids.indices.forall(i => actual(ids(i).asLong) == values(i) + 1L), "Incorrect rebuilt counters")
      }
      def median(xs: Seq[Double]): Double = {
        val ordered = xs.sorted
        (ordered((xs.size - 1) / 2) + ordered(xs.size / 2)) / 2
      }
      val counted = if (minutes > 1) perMinute.drop(1) else perMinute
      println("MEDIAN " + Seq("cmd95", "cmd99", "state95", "events95", "view95", "query95", "late99", "query99").zipWithIndex
        .map { case (name, i) => f"$name=${median(counted.map(_(i)))}%.2f" }.mkString(" ") +
        f" failures=${failures.get} drain=${Baseline.millis(drained.get)} rebuild=${rebuildEnded.getOrElse(0.0)}%.1fs")
      println(f"WAL ${(after.wal - before.wal) / 1048576.0}%.0f MB, ${(after.wal - before.wal).toDouble / sentCount}%.0f bytes per command")
      hotTables.foreach { t =>
        val updates = after.updates(t) - before.updates(t)
        println(f"TABLE $t updates=$updates hot=${100.0 * (after.hot(t) - before.hot(t)) / math.max(updates, 1)}%.1f%% " +
          f"size=${before.bytes(t) / 1048576.0}%.1f->${after.bytes(t) / 1048576.0}%.1f MB autovacuums=${after.vacuums(t) - before.vacuums(t)}")
      }
    } finally {
      Await.result(system.terminate(), 60.seconds)
      BenchDatabase.drop()
    }
  }
}
