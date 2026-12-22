package io.reactivecqrs.bench

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.commandhandler.AggregateCommandBusActor
import io.reactivecqrs.core.documentstore.{Document, NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.eventbus.EventsBusActor
import io.reactivecqrs.core.projection.{PostgresSubscriptionsState, ProjectionActor, SubscriptionType}
import io.reactivecqrs.core.uid.UidGeneratorActor
import io.reactivecqrs.core.util.BlockingDispatcher
import org.apache.pekko.actor.{ActorSystem, Props}
import org.apache.pekko.pattern.ask
import scalikejdbc._

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.LongAdder
import java.util.concurrent.locks.LockSupport
import scala.concurrent.{Await, ExecutionContext}
import scala.concurrent.duration._

/** Fixed arrivals independent of responses. Run with bench/runMain io.reactivecqrs.bench.ProjectionUpdates. */
object ProjectionUpdates {
  private val user = UserId(1)
  private val keys = 800
  private val count = keys * 3

  private class Samples {
    val sent = new ConcurrentHashMap[(AggregateId, Long), Long]()
    @volatile var visible = new Latencies
  }

  private class Listener(val subscriptionsState: PostgresSubscriptionsState, store: PostgresDocumentStore[Counter],
                         state: Boolean, samples: Samples) extends ProjectionActor {
    override protected val projectionName = "updates"
    override protected def receiveQuery: Receive = PartialFunction.empty
    private val last = scala.collection.mutable.Map.empty[AggregateId, Long]

    private def applied(id: AggregateId, value: Long): Unit = afterCommit {
      val now = System.nanoTime()
      (last.getOrElse(id, 0L) + 1L to value).foreach { v =>
        samples.visible.record(now - samples.sent.remove((id, v)))
      }
      last(id) = value
    }

    protected val listeners = if (state) List(AggregateListener[Counter] { (id, _, created, root) => implicit session =>
      val counter = root.get
      if (created) store.insertDocument(0, id.asLong, counter) else store.overwriteDocument(id.asLong, counter)
      applied(id, counter.value)
    }) else List(EventsListener[Counter] { (id, events) => implicit session =>
      events.foreach { event =>
        event.event match {
          case _: CounterCreated => store.insertDocument(0, id.asLong, Counter(0))
          case _: Incremented => store.updateExistingDocument(id.asLong, d => Document(Counter(d.document.value + 1)))
          case other => throw new IllegalArgumentException(other.getClass.getName)
        }
      }
      applied(id, events.last.version.asInt - 1L)
    })
  }

  private def run(state: Boolean): Unit = {
    BenchDatabase.init()
    val system = ActorSystem("updates")
    try {
      val stores = new BenchStores
      val subs = new PostgresSubscriptionsState(stores.typesNamesState).initSchema()
      val docs = new PostgresDocumentStore[Counter]("updates", stores.mpjsons, new NoopDocumentStoreCache)
      val samples = new Samples
      val listener = system.actorOf(Props(new Listener(subs, docs, state, samples)).withDispatcher(BlockingDispatcher.projections))
      val bus = system.actorOf(Props(new EventsBusActor()))
      val gen = system.actorOf(Props(new UidGeneratorActor(stores.aggregatesUids, stores.commandsUids, stores.sagasUids)))
      val commands = system.actorOf(AggregateCommandBusActor(new CounterContext, gen, stores.eventStore, stores.commandResponseState, bus))
      bus ! EventsBusActor.RegisterSubscribers(Seq(listener))
      val ids = Baseline.parallel(8)(_ => Vector.fill(keys / 8)(Baseline.send(commands, CreateCounter(user)).asInstanceOf[SuccessResponse].aggregateId)).flatten
      def drained(): Boolean = DB.readOnly { implicit s =>
        sql"SELECT NOT EXISTS(SELECT 1 FROM events_to_publish)".map(_.boolean(1)).single().get
      }
      require(Baseline.awaitUntil(60.seconds)(drained()).isDefined)
      val reads, updates = new LongAdder
      GlobalSettings.queryCompletionListener = (query, _, _) => {
        if (query.startsWith("SELECT version, document FROM projection_updates")) reads.increment()
        if (query.contains("UPDATE subscriptions")) updates.increment()
      }
      val note = "n" * 200
      val kind = if (state) SubscriptionType.AGGREGATES else SubscriptionType.EVENTS
      val fresh = new PostgresSubscriptionsState(stores.typesNamesState)
      for ((rate, round) <- Seq(2000, 2000, 2000, 2000, 4000, 4000, 4000).zipWithIndex) {
        reads.reset()
        updates.reset()
        samples.visible = new Latencies
        val commandsMs, late = new Latencies
        val start = System.nanoTime()
        val replies = Vector.tabulate(count) { i =>
          val id = ids(i % keys)
          val due = start + i * 1000000000L / rate
          while (System.nanoTime() < due) LockSupport.parkNanos(due - System.nanoTime())
          val sent = System.nanoTime()
          late.record(sent - due)
          samples.sent.put((id, (round * count + i) / keys + 1L), sent)
          ask(commands, Increment(user, id, note))(30.seconds).map { response =>
            commandsMs.record(System.nanoTime() - sent)
            require(response.isInstanceOf[SuccessResponse])
          }(ExecutionContext.parasitic)
        }
        replies.foreach(Await.result(_, 30.seconds))
        require(Baseline.awaitUntil(60.seconds)(drained()).isDefined)
        val visible = samples.visible
        require(samples.sent.isEmpty && visible.count == count)
        val expected = (round + 1) * count / keys
        DB.readOnly { implicit session =>
          require(sql"""SELECT count(*) FROM projection_updates WHERE (document->>'value')::bigint = $expected""".map(_.int(1)).single().get == keys)
        }
        val versions = fresh.lastVersions(classOf[Listener].getName, kind, ids)
        require(versions.size == keys && versions.values.forall(_.asInt == expected + 1))
        println(f"UPDATES state=$state round=$round rate=$rate late99=${late.percentileMillis(99)}%.2f " +
          f"cmd95=${commandsMs.percentileMillis(95)}%.2f commit50=${visible.percentileMillis(50)}%.2f " +
          f"commit95=${visible.percentileMillis(95)}%.2f commit99=${visible.percentileMillis(99)}%.2f reads=${reads.sum()} updates=${updates.sum()}")
      }
    } finally {
      Await.result(system.terminate(), 30.seconds)
      BenchDatabase.drop()
    }
  }

  case class Payload(text: String)

  private def large(): Unit = {
    BenchDatabase.init()
    try {
      val docs = new PostgresDocumentStore[Payload]("payloads", new io.mpjsons.MPJsons, new NoopDocumentStoreCache)
      val text = new scala.util.Random(1).alphanumeric.take(128 * 1024).mkString
      val original = Payload(text)
      DB.localTx { implicit s => docs.insertDocument(0, 1, original) }
      def wal(): Long = DB.readOnly { implicit s =>
        sql"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')".map(_.long(1)).single().get
      }
      for (changed <- Seq(false, true, false, true)) {
        DB.localTx { implicit s => docs.overwriteDocument(1, original) }
        val before = wal()
        val started = System.nanoTime()
        (1 to 100).foreach { i =>
          DB.localTx { implicit s => docs.overwriteDocument(1, if (changed) Payload(text + i) else original) }
        }
        val elapsed = (System.nanoTime() - started) / 1000000
        println(s"LARGE changed=$changed ms=$elapsed walBytes=${wal() - before}")
      }
    } finally BenchDatabase.drop()
  }

  def main(args: Array[String]): Unit = {
    java.util.Locale.setDefault(java.util.Locale.ROOT)
    args.headOption.getOrElse("state") match {
      case "large" => large()
      case "events" => run(state = false)
      case "state" => run(state = true)
      case _ => throw new IllegalArgumentException("Expected events, state or large")
    }
  }
}
