package io.reactivecqrs.bench

import io.reactivecqrs.api.id.AggregateId
import io.reactivecqrs.core.documentstore.{NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.projection.{PostgresSubscriptionsState, ProjectionActor, SubscriptionsState}
import io.reactivecqrs.core.rebuild.{ProjectionBuilder, Projections, ProjectionsSettings}
import io.reactivecqrs.core.rebuild.ProjectionSupervisor.{Builds, GetBuilds}
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.pattern.ask
import scalikejdbc._

import java.util.concurrent.atomic.LongAdder
import scala.concurrent.Await
import scala.concurrent.duration._

/** Insert-only control for ProjectionUpdates. Each build has a fresh subscriber and table. */
object ProjectionRebuilds {
  private class Listener(val subscriptionsState: SubscriptionsState, store: PostgresDocumentStore[Counter],
                         override protected val projectionName: String, state: Boolean) extends ProjectionActor {
    override protected def receiveQuery: Receive = PartialFunction.empty
    protected val listeners = if (state) List(AggregateListener[Counter] { (id, _, created, value) => implicit session =>
      require(created)
      store.insertDocument(0, id.asLong, value.get)
    }) else List(EventsListener[Counter] { (id, events) => implicit session =>
      require(events.head.event.isInstanceOf[CounterCreated])
      store.insertDocument(0, id.asLong, Counter(events.count(_.event.isInstanceOf[Incremented])))
    })
  }

  def main(args: Array[String]): Unit = {
    require(args.sameElements(Array("events")) || args.sameElements(Array("state")), "Expected events or state")
    val state = args.head == "state"
    BenchDatabase.init()
    val system = ActorSystem("rebuilds")
    val previous = GlobalSettings.queryCompletionListener
    try {
      val stores = new BenchStores
      val subs = new PostgresSubscriptionsState(stores.typesNamesState).initSchema()
      val ctx = new CounterContext
      Baseline.parallel(4) { worker =>
        (worker + 1 to 1000 by 4).foreach { i =>
          Baseline.writeHistory(stores, AggregateId(4000000000L + i), 20, "a" * 200)
        }
      }
      val inserts, updates = new LongAdder
      GlobalSettings.queryCompletionListener = (query, _, _) => {
        if (query.startsWith("INSERT INTO subscriptions ") || query.startsWith("INSERT INTO projection_rp")) inserts.increment()
        if (query.contains("UPDATE subscriptions ") || query.startsWith("UPDATE projection_rp")) updates.increment()
      }
      for (iteration <- 0 until 13) {
        val name = "rp" + iteration
        inserts.reset()
        updates.reset()
        val start = System.nanoTime()
        val runtime = new Projections(system, ProjectionsSettings(stores.eventStore, subs, stores.registry, Seq(ctx),
          ProjectionBuilder.BuilderSettings(restoreThreads = 4)))
        val ref = runtime.start[Listener](name, 1, name) { build =>
          new Listener(subs, new PostgresDocumentStore[Counter](build.documentStore(name), stores.mpjsons,
            new NoopDocumentStoreCache), name, state)
        }
        val deadline = 120.seconds.fromNow
        def complete(): Boolean = {
          val builds = Await.result(ask(ref, GetBuilds)(10.seconds), 10.seconds).asInstanceOf[Builds]
          builds.active.isDefined && builds.building.isEmpty
        }
        while (!complete()) {
          require(deadline.hasTimeLeft(), "Build timed out")
          Thread.sleep(10)
        }
        val ms = (System.nanoTime() - start) / 1000000
        DB.readOnly { implicit session =>
          val rows = SQL("SELECT count(*) FROM projection_" + name + "_v1 WHERE (document->>'value')::int = 19")
            .map(_.int(1)).single().get
          val versions = sql"""SELECT count(*) FROM subscriptions WHERE aggregate_version = 20
                                AND aggregate_id BETWEEN 4000000001 AND 4000001000""".map(_.int(1)).single().get
          require(rows == 1000 && versions == (iteration + 1) * 1000 && inserts.sum() == (if (state) 1001 else 1020) && updates.sum() == 0,
            s"rows=$rows versions=$versions inserts=$inserts updates=$updates")
        }
        println(s"REBUILD state=$state iteration=$iteration warmup=${iteration < 5} ms=$ms inserts=$inserts updates=$updates")
      }
    } finally {
      GlobalSettings.queryCompletionListener = previous
      Await.result(system.terminate(), 30.seconds)
      BenchDatabase.drop()
    }
  }
}
