package io.reactivecqrs.testdomain.spec

import io.mpjsons.MPJsons
import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, SpaceId, UserId}
import io.reactivecqrs.core.cluster.Singletons
import io.reactivecqrs.core.commandhandler.{AggregateCommandBusActor, PostgresCommandResponseState}
import io.reactivecqrs.core.documentstore.{Document, DocumentStore, NoopDocumentStoreCache, PostgresDocumentStore, UniqueTextIndex}
import io.reactivecqrs.core.eventbus.EventsBusActor
import io.reactivecqrs.core.eventbus.EventsBusActor.RegisterSubscribers
import io.reactivecqrs.core.eventstore.{AggregateScope, EventStoreState, PostgresEventStoreState, StoredAggregate}
import io.reactivecqrs.core.metrics.{Metrics, ReactiveMetrics, RecordingMetrics}
import io.reactivecqrs.core.projection.SubscribableProjectionActor.{ProjectionSubscriptionsCancelled, SubscribedForProjectionUpdates, SubscriptionUpdated}
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.ProjectionBuilder.{BuildCaughtUp, BuildStatus, BuilderSettings, GetBuildStatus}
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._
import io.reactivecqrs.core.rebuild._
import io.reactivecqrs.core.types.PostgresTypesNamesState
import io.reactivecqrs.core.uid.{PostgresUidGenerator, UidGeneratorActor}
import io.reactivecqrs.core.util.BlockingDispatcher
import io.reactivecqrs.testkit.{CommonSpec, TestDatabase, TestIds, TestSystems}
import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.{ActorRef, ActorSystem, Props}
import org.apache.pekko.testkit.{TestKit, TestProbe}
import scalikejdbc._

import scala.concurrent.duration._

case class GetNoteLines(id: AggregateId)
case object GetInstanceName
case object GetAllNoteLines
case class SubscribeToNotes(subscriptionId: String, listener: ActorRef)

/** The lines of each note, from its state; `shout` (a later version's code) keeps them in capitals. Pushes each update to
  * its subscribers, unless it is being rebuilt. */
// `buildDelayMillis`: each note takes that long while the projection is built, so a build can be watched at work.
// `resetFailure`: what a targeted rebuild's reset for a target fails with, if anything.
// `building`: called with each note applied while the projection is built.
class ManagedNotes(val subscriptionsState: SubscriptionsState, store: DocumentStore[NoteLines], shout: Boolean, buildDelayMillis: Long = 0,
                   resetFailure: RebuildTarget => Option[Throwable] = _ => None, building: BuildNote => Unit = _ => ())
  extends SubscribableProjectionActor {
  protected val listeners = List(AggregateListener[BuildNote] { (id, _, created, note) => implicit session =>
    note match {
      case Some(n) =>
        if (rebuilding && buildDelayMillis > 0) Thread.sleep(buildDelayMillis)
        if (rebuilding) building(n)
        val lines = NoteLines(n.title, if (shout) n.lines.map(_.toUpperCase) else n.lines)
        if (created) store.insertDocument(n.space, id.asLong, lines) else store.overwriteDocument(id.asLong, lines)
        if (!rebuilding) sendUpdate[NoteLines](lines)
      case None => store.removeDocument(id.asLong)
    }
  })

  // D63: what a targeted rebuild clears before the events come again.
  override protected def clearForRebuild(target: RebuildTarget)(implicit session: DBSession): Unit = {
    resetFailure(target).foreach(throw _)
    target match {
      case RebuildTarget.OneAggregate(id) => store.removeDocument(id.asLong)
      case RebuildTarget.OneSpace(space) => store.clearSpace(space.asLong)
      case RebuildTarget.OneType(_) => store.clearAllData()
    }
  }
  override protected def receiveQuery: Receive = {
    case GetNoteLines(id) => sender() ! store.getDocument(id.asLong).map(_.document)
    case GetInstanceName => sender() ! self.path.name
    case GetAllNoteLines => sender() ! store.findAll().map { case (id, doc) => AggregateId(id) -> doc.document }
  }
  override protected def receiveSubscriptionRequest: Receive = {
    case SubscribeToNotes(subscriptionId, listener) => handleSubscribe[NoteLines, NoteLines](subscriptionId, listener, lines => Some(lines))
  }
  override protected val projectionName: String = "ManagedNotes"
}

/** Every event of each note, from the events only: its builds take no state, so a context version leaves it alone. */
class ManagedNoteEvents(val subscriptionsState: SubscriptionsState, store: DocumentStore[NoteLog]) extends ProjectionActor {
  protected val listeners = List(EventsListener[BuildNote] { (id, events) => implicit session =>
    store.updateDocument(0, id.asLong, existing => Document(NoteLog(existing.map(_.document.entries).getOrElse(Vector()) ++ events.map(_.version.asInt.toString))))
  })
  override protected def receiveQuery: Receive = PartialFunction.empty
  override protected val projectionName: String = "ManagedNoteEvents"
}

/** The same projection, of a class of its own: the class names the subscriptions of a projection 0.12 built. */
class LegacyNotes(subscriptionsState: SubscriptionsState, store: DocumentStore[NoteLines]) extends ManagedNotes(subscriptionsState, store, shout = false)

/** A projection whose class 0.12 did not know: renamed since, so no subscriptions are stored under its name. */
class RenamedNotes(subscriptionsState: SubscriptionsState, store: DocumentStore[NoteLines]) extends ManagedNotes(subscriptionsState, store, shout = false)

/** The store, but a listing of space 77 in pages of 1 000 (a targeted rebuild's) waits after its last page, the empty one,
  * while `armed`: it counts `listed` down, then waits for `resume`. */
class PausingListing(mpjsons: MPJsons, typesNamesState: PostgresTypesNamesState) extends PostgresEventStoreState(mpjsons, typesNamesState) {
   var armed = false
  val listed = new java.util.concurrent.CountDownLatch(1)
  val resume = new java.util.concurrent.CountDownLatch(1)
  override def aggregatesOf(types: Seq[AggregateType], after: AggregateId, limit: Int, scope: AggregateScope): Seq[StoredAggregate] = {
    val page = super.aggregatesOf(types, after, limit, scope)
    if (armed && limit == 1000 && page.isEmpty && scope == AggregateScope.InSpace(io.reactivecqrs.api.id.SpaceId(77))) {
      armed = false
      listed.countDown()
      resume.await(10, java.util.concurrent.TimeUnit.SECONDS)
    }
    page
  }
}

/** The store, but the builder of a targeted rebuild of one aggregate lists it only once `stale` came, or after 10 s. */
class WaitingForStale(mpjsons: MPJsons, typesNamesState: PostgresTypesNamesState, stale: java.util.concurrent.CountDownLatch)
  extends PostgresEventStoreState(mpjsons, typesNamesState) {
  override def aggregatesOf(types: Seq[AggregateType], after: AggregateId, limit: Int, scope: AggregateScope): Seq[StoredAggregate] = {
    if (scope.isInstanceOf[AggregateScope.Only] && limit != 1000) stale.await(10, java.util.concurrent.TimeUnit.SECONDS) // 1 000: the reset's
    super.aggregatesOf(types, after, limit, scope)
  }
}

/** The registry, whose `failing`th read of a projection fails as a lost connection does. */
class FailingReadRegistry(failing: Int) extends PostgresProjectionRegistry {
  val reads = new java.util.concurrent.atomic.AtomicInteger()
  override def projection(name: String): Option[RegisteredProjection] =
    if (reads.incrementAndGet() == failing) throw new java.sql.SQLException("connection reset", "08006") else super.projection(name)
}

/** The registry, whose reads of a projection fail after the first one, while `unreadable`. */
class UnreadableRegistry extends PostgresProjectionRegistry {
  @volatile var unreadable = true
  private val reads = new java.util.concurrent.atomic.AtomicInteger()
  override def projection(name: String): Option[RegisteredProjection] =
    if (reads.incrementAndGet() > 1 && unreadable) throw new java.sql.SQLException("connection reset", "08006") else super.projection(name)
}

/** The registry, where a build's start commits and then fails, once `lose` is set: its answer is lost on the way back. */
class StartAnswerLostRegistry extends PostgresProjectionRegistry {
  val lose = new java.util.concurrent.atomic.AtomicBoolean()
  override def startBuild(name: String, version: Int, contexts: Map[String, Int]): BuildRecord = {
    val started = super.startBuild(name, version, contexts)
    if (lose.getAndSet(false)) throw new java.sql.SQLException("connection reset", "08006") else started
  }
}

/** The store, whose look for the aggregates deleted for good, which a catch-up begins with, waits for `goOn`. */
class HeldSweep(mpjsons: MPJsons, typesNamesState: PostgresTypesNamesState) extends PostgresEventStoreState(mpjsons, typesNamesState) {
  val sweeping = new java.util.concurrent.CountDownLatch(1)
  val goOn = new java.util.concurrent.CountDownLatch(1)
  override def missingAggregates(aggregateIds: Seq[AggregateId]): Seq[AggregateId] = {
    sweeping.countDown()
    goOn.await(60, java.util.concurrent.TimeUnit.SECONDS)
    super.missingAggregates(aggregateIds)
  }
}

case class MemoText(text: String)
case class GetMemoText(id: AggregateId)

/** Each memo's text, from its events; a memo deleted for good loses its document. While it is built, each memo takes
  * `buildDelayMillis`, so a build can be seen at work. */
class MemoTexts(val subscriptionsState: SubscriptionsState, store: DocumentStore[MemoText], buildDelayMillis: Long = 0) extends ProjectionActor {
  protected val listeners = List(EventsListener[Memo] { (id, events) => implicit session =>
    if (rebuilding && buildDelayMillis > 0) Thread.sleep(buildDelayMillis)
    events.foreach(_.event match {
      case MemoWritten(text) => store.insertDocument(0, id.asLong, MemoText(text))
      case _: MemoErased => store.removeDocument(id.asLong)
      case _ => ()
    })
  })
  override protected def receiveQuery: Receive = {
    case GetMemoText(id) => sender() ! store.getDocument(id.asLong).map(_.document)
  }
  override protected val projectionName: String = "MemoTexts"
}

case class GetNoteLog(id: AggregateId)

/** Every version of each note; a line "stop" makes the instance stop itself, as a fatal error would. */
class StoppingNotes(val subscriptionsState: SubscriptionsState, store: DocumentStore[NoteLog], stopped: java.util.concurrent.CountDownLatch) extends ProjectionActor {
  protected val listeners = List(EventsListener[BuildNote] { (id, events) => implicit session =>
    store.updateDocument(0, id.asLong, existing => Document(NoteLog(existing.map(_.document.entries).getOrElse(Vector()) ++ events.map(_.version.asInt.toString))))
    if (events.exists(_.event == BuildNoteLineAdded("stop"))) context.stop(self)
  })
  override def postStop(): Unit = {
    super.postStop()
    stopped.countDown()
  }
  override protected def receiveQuery: Receive = {
    case GetNoteLog(id) => sender() ! store.getDocument(id.asLong).map(_.document)
  }
  override protected val projectionName: String = "StoppingNotes"
}

/** The registry, whose first switch commits and then fails, as when the answer is lost on the way back (F235). */
class SwitchAnswerLostRegistry extends PostgresProjectionRegistry {
  private val lost = new java.util.concurrent.atomic.AtomicBoolean(true)
  override def switch(name: String, build: Int): Boolean = {
    val switched = super.switch(name, build)
    if (lost.getAndSet(false)) throw new java.sql.SQLException("connection reset", "08006") else switched
  }
}

class BuildNoteContextV2 extends BuildNoteContext {
  override val version: Int = 2
}

// D57, D70, D63: managed projections are built in tables of their own and switch over in one update.
class ProjectionsSpec extends CommonSpec {

  TestDatabase.init()

  private val mpjsons = new MPJsons
  private val typesNamesState = new PostgresTypesNamesState().initSchema()
  private val eventStore = new PostgresEventStoreState(mpjsons, typesNamesState).initSchema()
  private val subscriptions = new PostgresSubscriptionsState(typesNamesState).initSchema()
  private val responses = new PostgresCommandResponseState(mpjsons, typesNamesState).initSchema()
  private val registry = new PostgresProjectionRegistry().initSchema()
  private val uidGenerator = system.actorOf(Props(new UidGeneratorActor(
    new PostgresUidGenerator("aggregates_uids_seq"), new PostgresUidGenerator("commands_uids_seq"), new PostgresUidGenerator("sagas_uids_seq"))))
  private val userId = UserId(1)
  private var systems = 0

  /** One system on a node: an event bus, a command bus of notes and the managed projections `start` makes. */
  private class Node(context: AggregateContext[BuildNote] = new BuildNoteContext, settings: BuilderSettings = BuilderSettings(pageSize = 20, chunkEvents = 10),
                     registryOf: ProjectionRegistry = registry, storeOf: EventStoreState = eventStore, dropOrphans: Boolean = true,
                     buildsAtOnce: Int = 2, contexts: Option[Seq[AggregateContext[_]]] = None, repairsAtOnce: Int = 2, on: ActorSystem = system)
                    (start: Projections => Seq[ActorRef]) {
    systems += 1
    val bus: ActorRef = on.actorOf(Props(new EventsBusActor()), "m4p-bus-" + systems)
    val notes: ActorRef = on.actorOf(AggregateCommandBusActor(context, uidGenerator, eventStore, responses, bus))
    val projections = new ProjectionsOf(new Projections(on, ProjectionsSettings(storeOf, subscriptions, registryOf, contexts.getOrElse(Seq(context)), settings,
      buildsAtOnce = buildsAtOnce, restartAfter = 1.second, dropOrphans = dropOrphans, dropRetryAfter = 1.second, repairsAtOnce = repairsAtOnce)), systems)
    val supervisors: Seq[ActorRef] = start(projections.runtime)
    bus ! RegisterSubscribers(supervisors)

    def send(command: AnyRef): SuccessResponse = notes.askFor[CustomCommandResponse[_]](command) match {
      case success: SuccessResponse => success
      case other => fail("command failed: " + other)
    }
    def create(title: String, lines: String*): AggregateId = createIn(0, title, lines: _*)
    def createIn(space: Long, title: String, lines: String*): AggregateId = {
      val id = send(CreateBuildNote(userId, title, space)).aggregateId
      lines.zipWithIndex.foreach { case (line, i) => send(AddBuildNoteLine(userId, id, AggregateVersion(i + 1), line)) }
      id
    }

    def stop(): Unit = {
      supervisors.foreach(Singletons.stop(on, _)) // in a cluster, the singleton too
      Seq(bus, notes).foreach(on.stop)
    }
  }

  /** The runtime with names unique to its node, as each node of the test runs in one actor system. */
  private class ProjectionsOf(val runtime: Projections, node: Int)

  private def notesProjection(projections: Projections, name: String, version: Int, table: String, whileBuilding: WhileBuilding = ServeLive,
                              buildDelayMillis: Long = 0): ActorRef =
    projections.start[ManagedNotes](name, version, name + "-" + systems, whileBuilding) { build =>
      new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore(table), mpjsons, new NoopDocumentStoreCache), shout = version > 1,
        buildDelayMillis)
    }

  private def builds(supervisor: ActorRef): Builds = supervisor.askFor[Builds](GetBuilds, 5.seconds)

  private def switchedTo(supervisor: ActorRef, build: Int): Unit =
    awaitAssert({
      val now = builds(supervisor)
      (now.active.map(_.number), now.building) mustBe ((Some(build), None))
    }, 60.seconds, 100.millis)

  /** Version 1 live with a note of one line; then version 2 in its place, serving stale while it is built and `meanwhile`
    * runs; then stopped, with build 2 in progress. */
  private def staleBuildOf(name: String, table: String)(meanwhile: (Node, AggregateId) => Unit): AggregateId = {
    var v1: ActorRef = null
    val first = new Node()(projections => { v1 = notesProjection(projections, name, 1, table); Seq(v1) })
    val note = first.create("note", "one")
    switchedTo(v1, 1)
    awaitAssert(linesOf(v1, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
    (1 to 100).foreach(i => first.create("filler " + i))
    first.stop()
    var v2: ActorRef = null
    val second = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
      v2 = notesProjection(projections, name, 2, table, whileBuilding = ServeStale, buildDelayMillis = 30); Seq(v2)
    })
    awaitAssert(builds(v2).building.map(_.number) mustBe Some(2), 10.seconds)
    meanwhile(second, note)
    Thread.sleep(500)
    linesOf(v2, note) mustBe Some(NoteLines("note", Vector("one"))) // served unchanged
    second.stop()
    note
  }

  /** Version 1 live with a note of the line "secret", then version 2 in its place, building; once build 2 has the note, its
    * line becomes "erased" in the store, as an erasure's rewrite does, and the note is rebuilt. Build 2's reset for it
    * fails while `failure`, given its instance, gives something. */
  private def erasedDuringBuild(name: String, table: String, failure: ActorRef => Option[Throwable]): (Node, ActorRef, AggregateId) = {
    var v1: ActorRef = null
    val first = new Node()(projections => { v1 = notesProjection(projections, name, 1, table); Seq(v1) })
    val note = first.create("note", "secret")
    switchedTo(v1, 1)
    (1 to 60).foreach(i => first.create("filler " + i))
    first.stop()
    var v2: ActorRef = null
    val second = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
      v2 = projections.start[ManagedNotes](name, 2, name + "-" + systems) { build =>
        lazy val notes: ManagedNotes = new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore(table), mpjsons,
          new NoopDocumentStoreCache), shout = false,
          buildDelayMillis = 10, resetFailure = _ => if (build.number == 2) failure(notes.self) else None) // every note of the spec's store takes it
        notes
      }
      Seq(v2)
    })
    awaitAssert(registry.projection(name).get.building.exists(b => b.number == 2 && b.position.position >= note.asLong) mustBe true, 60.seconds, 20.millis)
    DB.autoCommit(implicit s => sql"UPDATE events SET event = replace(event, 'secret', 'erased') WHERE aggregate_id = ${note.asLong}".update()) must be > 0
    v2.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(note)), 30.seconds)
    builds(v2).building.map(_.number) mustBe Some(2) // its own rebuild of the note waits until it caught up
    (second, v2, note)
  }

  /** Version 1 of a projection live with two notes, whose documents were damaged while it was stopped, started again with a
    * rebuild of the first one that the stop interrupted; `failure`: of its resets. */
  private def damagedWithPending(name: String, table: String, registryOf: ProjectionRegistry, failure: (ActorRef, RebuildTarget) => Option[Throwable]): (Node, ActorRef, AggregateId, AggregateId) = {
    var before: ActorRef = null
    val first = new Node()(projections => { before = notesProjection(projections, name, 1, table); Seq(before) })
    val (note, other) = (first.create("note", "one"), first.create("other", "two"))
    switchedTo(before, 1)
    Seq(note, other).foreach(id => awaitAssert(linesOf(before, id).isDefined mustBe true, 10.seconds))
    first.stop()
    DB.autoCommit(implicit s => SQL(s"""UPDATE projection_${table}_v1 SET document = '{"title":"damaged","lines":[]}'""").update.apply())
    registry.setPendingTarget(name, Some("aggregate:" + note.asLong))
    var after: ActorRef = null
    val second = new Node(registryOf = registryOf)(projections => {
      after = projections.start[ManagedNotes](name, 1, name + "-" + systems) { build =>
        lazy val notes: ManagedNotes = new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore(table), mpjsons,
          new NoopDocumentStoreCache), shout = false, resetFailure = target => failure(notes.self, target))
        notes
      }
      Seq(after)
    })
    (second, after, note, other)
  }

  /** Version 1 of a projection live with a note, which owes a catch-up, whose sweep waits in `held`; then built again, its
    * build 2 waiting for `build` in its first note, and the note asked to be rebuilt by `asker`. `also` starts others. */
  private def builtDuringCatchUp(name: String, table: String, held: HeldSweep, build: java.util.concurrent.CountDownLatch, asker: TestProbe, repairsAtOnce: Int = 2)
                                (also: Projections => Seq[ActorRef] = _ => Nil): (Node, ActorRef, AggregateId) = {
    var before: ActorRef = null
    val first = new Node()(projections => { before = notesProjection(projections, name, 1, table); Seq(before) })
    val note = first.createIn(91, "note", "one")
    switchedTo(before, 1)
    awaitAssert(linesOf(before, note).isDefined mustBe true, 10.seconds)
    first.stop()
    registry.setPendingTarget(name, Some("catch-up"))
    var after: ActorRef = null
    val second = new Node(storeOf = held, repairsAtOnce = repairsAtOnce)(projections => {
      after = projections.start[ManagedNotes](name, 1, name + "-" + systems) { made =>
        new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](made.documentStore(table), mpjsons, new NoopDocumentStoreCache), shout = false,
          building = _ => if (made.number == 2) build.await(60, java.util.concurrent.TimeUnit.SECONDS): Unit)
      }
      after +: also(projections)
    })
    held.sweeping.await(20, java.util.concurrent.TimeUnit.SECONDS) mustBe true
    after.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
    asker.send(after, RebuildAggregates(RebuildTarget.OneAggregate(note)))
    (second, after, note)
  }

  private def linesOf(supervisor: ActorRef, id: AggregateId): Option[NoteLines] = supervisor.askFor[Option[NoteLines]](GetNoteLines(id), 5.seconds)

  /** As 0.12's rebuild recorded the version of a projection it built. */
  private def recordedBy012(name: String, version: Int): Unit = DB.autoCommit { implicit s =>
    sql"CREATE TABLE IF NOT EXISTS components_versions (component_name VARCHAR(255) NOT NULL, component_type SMALLINT NOT NULL, component_version INT NOT NULL)".execute()
    sql"INSERT INTO components_versions VALUES ($name, 2, $version)".update()
  }

  private def typeId(subscriber: String): Short = typesNamesState.typeIdByClassName(subscriber)

  /** Stores a version under the subscriber, as a build of that name would have. */
  private def storeVersion(subscriber: String, aggregateId: Long, version: Int): Unit = {
    val id = typeId(subscriber)
    DB.autoCommit { implicit s =>
      sql"""INSERT INTO subscriptions (id, subscriber_type_id, subscription_type, aggregate_id, aggregate_version)
           | VALUES (nextval('subscriptions_seq'), $id, 1, $aggregateId, $version)""".stripMargin.update()
    }
  }

  /** Stores, under `to`, every version stored under `from`. */
  private def copyVersions(from: String, to: String): Unit = {
    val (source, target) = (typeId(from), typeId(to))
    DB.autoCommit { implicit s =>
      sql"""INSERT INTO subscriptions (id, subscriber_type_id, subscription_type, aggregate_id, aggregate_version)
           | SELECT nextval('subscriptions_seq'), $target, subscription_type, aggregate_id, aggregate_version
           | FROM subscriptions WHERE subscriber_type_id = $source""".stripMargin.update()
    }
  }

  private def tableExists(table: String): Boolean = DB.readOnly(implicit s => sql"SELECT to_regclass($table) IS NOT NULL".map(_.boolean(1)).single().get)

  Feature("Threads of their own (A6)") {

    Scenario("projections that all wait for their locked tables leave the commands their threads") {
      val names = (1 to 4).map(i => "m4p_threads_" + i)
      val few = TestSystems.newSystem("few-threads", ConfigFactory.parseString("reactivecqrs { blocking-dispatcher.thread-pool-executor.fixed-pool-size = 3\n" +
        "projection-dispatcher.thread-pool-executor.fixed-pool-size = 3 }"))
      try {
        var projections = Seq.empty[ActorRef]
        val node = new Node(on = few)(runtime => {
          projections = names.map(name => runtime.start[ManagedNoteEvents](name, 1, name + "-" + systems) { build =>
            new ManagedNoteEvents(subscriptions, new PostgresDocumentStore[NoteLog](build.documentStore(name), mpjsons, new NoopDocumentStoreCache))
          })
          projections
        })
        node.create("first")
        projections.foreach(switchedTo(_, 1))

        val holder = ConnectionPool.borrow()
        holder.setAutoCommit(false)
        try {
          names.foreach(name => holder.createStatement().execute(s"LOCK TABLE projection_${name}_v1 IN ACCESS EXCLUSIVE MODE"))
          val ids = (1 to 30).map(i => node.create("note " + i)) // each answered within the ask's 5 seconds
          holder.rollback()
          def entriesOf(name: String): Long = DB.readOnly(implicit s => SQL(s"SELECT count(*) FROM projection_${name}_v1").map(_.long(1)).single().get)
          names.foreach(name => awaitAssert(entriesOf(name) must be >= (ids.size + 1).toLong, 20.seconds))
        } finally {
          holder.rollback()
          holder.close()
        }
        node.stop()
      } finally TestKit.shutdownActorSystem(few)
    }
  }

  Feature("A managed projection (D57, D70)") {

    Scenario("F235 a switch that committed although it was reported failed is found done when tried again") {
      var supervisor: ActorRef = null
      val node = new Node(registryOf = new SwitchAnswerLostRegistry().initSchema())(projections => {
        supervisor = notesProjection(projections, "m4p-lost-switch", 1, "m4p_lost_switch"); Seq(supervisor)
      })
      node.create("a", "x")
      switchedTo(supervisor, 1)
      node.stop()
    }

    Scenario("F258 the instances of two projections have names of their own, which name the projection") {
      var supervisors = Seq.empty[ActorRef]
      val node = new Node()(projections => {
        supervisors = Seq(notesProjection(projections, "m4p-named-a", 1, "m4p_named_a"), notesProjection(projections, "m4p-named-b", 1, "m4p_named_b"))
        supervisors
      })
      supervisors.foreach(switchedTo(_, 1))

      val names = supervisors.map(_.askFor[String](GetInstanceName, 5.seconds))
      names.distinct.size mustBe 2
      names.head must startWith("m4p-named-a-")
      node.stop()
    }

    Scenario("a new projection is built from the store first, serving meanwhile, and is live afterwards") {
      Given("notes stored before the projection exists")
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-new", 1, "m4p_new"); Seq(supervisor) })
      val (a, b) = (node.create("a", "x"), node.create("b", "y", "z"))

      Then("its first build gets them and switches; the registry names it, its tables have the build's suffix")
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, b) mustBe Some(NoteLines("b", Vector("y", "z"))), 10.seconds)
      linesOf(supervisor, a) mustBe Some(NoteLines("a", Vector("x")))
      registry.projection("m4p-new").get.active.map(b => (b.suffix, b.subscriber)) mustBe Some(("_v1", "projection:m4p-new_v1"))
      tableExists("projection_m4p_new_v1") mustBe true

      And("events after the build reach it live")
      node.send(AddBuildNoteLine(userId, a, AggregateVersion(2), "later"))
      awaitAssert(linesOf(supervisor, a) mustBe Some(NoteLines("a", Vector("x", "later"))), 10.seconds)
      node.stop()
    }

    Scenario("a new version is built in its own tables while the active one serves, then takes over in one update and the old tables go") {
      Given("version 1, built and live")
      var v1: ActorRef = null
      val first = new Node()(projections => { v1 = notesProjection(projections, "m4p-bump", 1, "m4p_bump"); Seq(v1) })
      val note = first.create("note", "one")
      // Enough notes that version 2's build, 30 ms each, takes seconds: on a cluster the first question through the
      // singleton's proxy waits about a second for it to be found (found on a cluster of one).
      (1 to 100).foreach(i => first.create("filler " + i))
      switchedTo(v1, 1)
      awaitAssert(linesOf(v1, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
      val oldSubscriber = registry.projection("m4p-bump").get.active.get.subscriber
      first.stop()

      When("the code at version 2 starts, building slowly")
      var v2: ActorRef = null
      val second = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        v2 = notesProjection(projections, "m4p-bump", 2, "m4p_bump", buildDelayMillis = 30); Seq(v2)
      })
      awaitAssert(builds(v2).building.map(_.number) mustBe Some(2), 10.seconds)

      Then("version 1's tables answer meanwhile, kept live by the new code (ServeLive)")
      linesOf(v2, note) mustBe Some(NoteLines("note", Vector("one")))

      And("version 2 replaces it once caught up: its own data, the old tables and subscriptions dropped")
      switchedTo(v2, 2)
      awaitAssert(linesOf(v2, note) mustBe Some(NoteLines("note", Vector("ONE"))), 10.seconds)
      awaitAssert(tableExists("projection_m4p_bump_v1") mustBe false, 10.seconds)
      tableExists("projection_m4p_bump_v2") mustBe true
      subscriptions.hasSubscriptions(oldSubscriber) mustBe false
      second.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two"))
      awaitAssert(linesOf(v2, note) mustBe Some(NoteLines("note", Vector("ONE", "TWO"))), 10.seconds)
      second.stop()
    }

    Scenario("a registry that fails at the switch: the switch is tried again, and the projection goes on taking events (AR7)") {
      Given("a registry whose first switch fails")
      val failing = new PostgresProjectionRegistry {
        private val failures = new java.util.concurrent.atomic.AtomicInteger(1)
        override def switch(name: String, build: Int): Boolean =
          if (failures.getAndDecrement() > 0) throw new IllegalStateException("database unavailable") else super.switch(name, build)
      }
      var supervisor: ActorRef = null
      val node = new Node(registryOf = failing)(projections => { supervisor = notesProjection(projections, "m4p-flaky", 1, "m4p_flaky"); Seq(supervisor) })
      val note = node.create("note", "one")

      Then("it switches at a later try, and events after it reach the projection")
      switchedTo(supervisor, 1)
      node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two"))
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one", "two"))), 10.seconds)
      node.stop()
    }

    Scenario("a build whose instance cannot start leaves the active build serving and taking events, and starts again (F110)") {
      Given("version 1, built and live")
      var v1: ActorRef = null
      val first = new Node()(projections => { v1 = notesProjection(projections, "m4p-broken", 1, "m4p_broken"); Seq(v1) })
      val note = first.create("note", "one")
      switchedTo(v1, 1)
      first.stop()

      When("version 2 starts, and its build's instance fails to start until its store is repaired")
      val repaired = new java.util.concurrent.atomic.AtomicBoolean(false)
      val attempts = new java.util.concurrent.atomic.AtomicInteger(0)
      var v2: ActorRef = null
      val second = new Node()(projections => {
        v2 = projections.start[ManagedNotes]("m4p-broken", 2, "m4p-broken-" + systems) { build =>
          if (build.number > 1 && attempts.incrementAndGet() > 0 && !repaired.get()) throw new IllegalStateException("its store cannot be made")
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_broken"), mpjsons, new NoopDocumentStoreCache), shout = build.version > 1)
        }
        Seq(v2)
      })

      Then("version 1 serves, and takes events, while the build fails and is tried again")
      awaitAssert(attempts.get() must be >= 2, 10.seconds, 10.millis)

      And("the build's status says why it does not move: its instance stopped, with what it failed on, and that it starts again (D98)")
      awaitAssert({
        val waiting = v2.askFor[BuildStatus](GetBuildStatus, 5.seconds)
        waiting.phase mustBe "Waiting"
        waiting.retrying.get must (startWith("the build's instance stopped: ") and include("its store cannot be made") and include("it starts again in"))
        waiting.retryingSince mustBe defined
      }, 10.seconds, 20.millis)
      second.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two"))
      awaitAssert(linesOf(v2, note) mustBe Some(NoteLines("note", Vector("one", "two"))), 10.seconds, 20.millis)

      And("version 2 is built once its store is repaired, and takes over")
      repaired.set(true)
      switchedTo(v2, 2)
      awaitAssert(linesOf(v2, note) mustBe Some(NoteLines("note", Vector("ONE", "TWO"))), 10.seconds)
      second.stop()
    }

    Scenario("F356 a projection whose serving instance cannot start says so in its status, with the cause, and serves once it can") {
      Given("a projection whose instance fails to start")
      val repaired = new java.util.concurrent.atomic.AtomicBoolean(false)
      var supervisor: ActorRef = null
      val node = new Node()(projections => {
        supervisor = projections.start[ManagedNotes]("m4p-unstartable", 1, "m4p-unstartable-" + systems) { build =>
          if (!repaired.get()) throw new IllegalStateException("its store cannot be made")
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_unstartable"), mpjsons, new NoopDocumentStoreCache), shout = false)
        }
        Seq(supervisor)
      })

      Then("its status is answered while it starts again and again: what stopped, with what, and that it starts again")
      awaitAssert({
        val starting = supervisor.askFor[BuildStatus](GetBuildStatus, 1.second)
        starting.phase mustBe "Starting"
        starting.retrying.get must (startWith("the instance that serves stopped: ") and include("its store cannot be made") and include("it starts again in"))
        starting.retryingSince mustBe defined
      }, 10.seconds, 50.millis)

      When("it can start")
      repaired.set(true)
      val note = node.create("unstartable", "one")

      Then("it serves, and its status no longer says it is retried")
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("unstartable", Vector("one"))), 20.seconds)
      awaitAssert(supervisor.askFor[BuildStatus](GetBuildStatus, 1.second).retrying mustBe None, 20.seconds)
      node.stop()
    }

    Scenario("a new version that declares an index the active build's documents violate leaves the active build serving with its own indexes (F189)") {
      Given("version 1, built and live, with two notes of one title")
      var v1: ActorRef = null
      val first = new Node()(projections => { v1 = notesProjection(projections, "m4p-index", 1, "m4p_index"); Seq(v1) })
      val (a, b) = (first.create("same", "one"), first.create("same", "other"))
      switchedTo(v1, 1)
      awaitAssert(linesOf(v1, b) mustBe Some(NoteLines("same", Vector("other"))), 10.seconds)
      first.stop()

      When("version 2 starts, its store declaring titles unique")
      var v2: ActorRef = null
      val second = new Node()(projections => {
        v2 = projections.start[ManagedNotes]("m4p-index", 2, "m4p-index-" + systems) { build =>
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_index"), mpjsons,
            new NoopDocumentStoreCache, Seq(UniqueTextIndex(1, Seq("title")))), shout = build.version > 1)
        }
        Seq(v2)
      })

      Then("the supervisor answers, version 1 serves and takes events, and its table has not got version 2's index")
      awaitAssert(builds(v2).building.map(_.number) mustBe Some(2), 10.seconds)
      linesOf(v2, a).map(_.title) mustBe Some("same")
      second.send(AddBuildNoteLine(userId, a, AggregateVersion(2), "two"))
      awaitAssert(linesOf(v2, a).map(_.lines.map(_.toLowerCase)) mustBe Some(Vector("one", "two")), 10.seconds)
      DB.readOnly(implicit s => sql"SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'projection_m4p_index_v1'"
        .map(_.int(1)).single().get) mustBe 2 // its primary key and its space_id index (F217) only
      second.stop()
    }

    Scenario("an instance that stops by itself loses no event: what it did not take stays in the outbox (F110, I3)") {
      Given("a projection, live, of two notes")
      val stopped = new java.util.concurrent.CountDownLatch(1)
      var supervisor: ActorRef = null
      val node = new Node()(projections => {
        supervisor = projections.start[StoppingNotes]("m4p-stopping", 1, "m4p-stopping-" + systems) { build =>
          new StoppingNotes(subscriptions, new PostgresDocumentStore[NoteLog](build.documentStore("m4p_stopping"), mpjsons, new NoopDocumentStoreCache), stopped)
        }
        Seq(supervisor)
      })
      val (a, c) = (node.create("a"), node.create("c"))
      switchedTo(supervisor, 1)
      def logOf(id: AggregateId): Option[NoteLog] = supervisor.askFor[Option[NoteLog]](GetNoteLog(id), 5.seconds)
      awaitAssert(logOf(c) mustBe Some(NoteLog(Vector("1"))), 10.seconds)

      When("its instance stops by itself, and an event of the other note is stored while it starts again")
      node.send(AddBuildNoteLine(userId, a, AggregateVersion(1), "stop"))
      stopped.await(10, java.util.concurrent.TimeUnit.SECONDS) mustBe true
      node.send(AddBuildNoteLine(userId, c, AggregateVersion(1), "late"))

      Then("once a new instance serves, that event is either applied or still waits in the outbox")
      awaitAssert(logOf(a).map(_.entries) mustBe Some(Vector("1", "2")), 10.seconds)
      (logOf(c).exists(_.entries.contains("2")) || eventStore.oldestVersionToPublish(c).contains(AggregateVersion(2))) mustBe true

      And("the projection gets it with the note's next event, from its owner")
      node.send(AddBuildNoteLine(userId, c, AggregateVersion(2), "next"))
      awaitAssert(logOf(c) mustBe Some(NoteLog(Vector("1", "2", "3"))), 10.seconds)
      node.stop()
    }

    Scenario("an aggregate deleted for good while a projection is built is not left in the new build (F111)") {
      Given("memos stored before the projection exists, and its build delivering them slowly")
      val memoContext = new MemoContext
      val bus = system.actorOf(Props(new EventsBusActor()))
      val memos = system.actorOf(AggregateCommandBusActor(memoContext, uidGenerator, eventStore, responses, bus))
      def send(command: AnyRef): Unit = memos.askFor[CustomCommandResponse[_]](command) mustBe a[SuccessResponse]
      val ids = (1 to 60).map(_ => AggregateId(TestIds.aggregate()))
      ids.foreach(id => send(WriteMemo(userId, id, "memo " + id.asLong)))
      val firstEvent = DB.readOnly(implicit s => sql"SELECT id FROM events WHERE aggregate_id = ${ids.head.asLong}".map(_.long(1)).single().get)
      val runtime = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry, Seq(memoContext),
        BuilderSettings(pageSize = 1, chunkEvents = 1), restartAfter = 1.second))
      val supervisor = runtime.start[MemoTexts]("m4p-memos", 1, "m4p-memos") { build =>
        new MemoTexts(subscriptions, new PostgresDocumentStore[MemoText](build.documentStore("m4p_memos"), mpjsons, new NoopDocumentStoreCache),
          buildDelayMillis = 30)
      }
      bus ! RegisterSubscribers(Seq(supervisor))
      awaitAssert(registry.projection("m4p-memos").get.building.exists(_.position.position >= firstEvent) mustBe true, 30.seconds, 5.millis)

      When("the first memo, which the build has, is deleted for good")
      send(EraseMemo(userId, ids.head, AggregateVersion(1)))

      Then("once built, the projection does not have it, and the memo is deleted")
      switchedTo(supervisor, 1)
      awaitAssert(supervisor.askFor[Option[MemoText]](GetMemoText(ids.head), 5.seconds) mustBe None, 10.seconds)
      supervisor.askFor[Option[MemoText]](GetMemoText(ids.last), 5.seconds) mustBe Some(MemoText("memo " + ids.last.asLong))
      awaitAssert(DB.readOnly(implicit s => sql"SELECT count(*) FROM events WHERE aggregate_id = ${ids.head.asLong}".map(_.int(1)).single().get) mustBe 0, 10.seconds)
      Singletons.stop(system, supervisor)
      Seq(bus, memos).foreach(system.stop)
    }

    Scenario("a build retired before a stop let it be dropped is dropped at the next start (F116)") {
      Given("a projection whose registry switched to another build, stopped before the old one was dropped")
      var first: ActorRef = null
      val node = new Node()(projections => { first = notesProjection(projections, "m4p-orphan", 1, "m4p_orphan"); Seq(first) })
      val note = node.create("note", "x")
      switchedTo(first, 1)
      awaitAssert(linesOf(first, note).isDefined mustBe true, 10.seconds)
      val orphan = registry.projection("m4p-orphan").get.active.get
      node.stop()
      registry.startBuild("m4p-orphan", 1, Map.empty)
      registry.switch("m4p-orphan", 2) mustBe true
      tableExists("projection_m4p_orphan_v1") mustBe true
      subscriptions.hasSubscriptions(orphan.subscriber) mustBe true

      When("the projection starts again")
      var again: ActorRef = null
      val next = new Node()(projections => { again = notesProjection(projections, "m4p-orphan", 1, "m4p_orphan"); Seq(again) })
      awaitAssert(builds(again).active.map(_.number) mustBe Some(2), 10.seconds)

      Then("the retired build's tables, versions and registry row are gone")
      awaitAssert(tableExists("projection_m4p_orphan_v1") mustBe false, 10.seconds)
      subscriptions.hasSubscriptions(orphan.subscriber) mustBe false
      registry.builds("m4p-orphan").map(_.number) mustBe Seq(2)
      next.stop()
    }

    Scenario("a build continues after a stop from the position it saved") {
      Given("many notes, and a build stopped midway")
      val writer = new Node()(_ => Nil)
      val ids = (1 to 20).map(n => writer.create("note " + n, "line"))
      writer.stop()
      var built: ActorRef = null
      val slow = BuilderSettings(pageSize = 2, chunkEvents = 2)
      val first = new Node(settings = slow)(projections => { built = notesProjection(projections, "m4p-resume", 1, "m4p_resume"); Seq(built) })
      awaitAssert(registry.projection("m4p-resume").get.building.exists(_.position.position > 0) mustBe true, 30.seconds, 20.millis)
      first.stop()
      val stoppedAt = registry.projection("m4p-resume").get.building.get.position

      When("the projection starts again")
      var again: ActorRef = null
      val second = new Node()(projections => { again = notesProjection(projections, "m4p-resume", 1, "m4p_resume"); Seq(again) })

      Then("the same build goes on from where it was, and ends with every note")
      stoppedAt.bulkDone mustBe false
      switchedTo(again, 1)
      ids.foreach(id => linesOf(again, id).map(_.lines) mustBe Some(Vector("line")))
      second.stop()
    }

    Scenario("a host watches a build's progress through the supervisor: the builder's status, and the position it saved (F152)") {
      Given("notes, and a new projection building them slowly")
      val writer = new Node()(_ => Nil)
      (1 to 100).foreach(n => writer.create("note " + n, "line"))
      writer.stop()
      var built: ActorRef = null
      val node = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        built = notesProjection(projections, "m4p-watch", 1, "m4p_watch", buildDelayMillis = 30); Seq(built)
      })
      def status(): BuildStatus = built.askFor[BuildStatus](GetBuildStatus, 5.seconds)

      Then("while it builds, the status is the builder's, and GetBuilds gives the position the builder saved")
      awaitAssert({
        val now = status()
        now.phase mustBe "Bulk"
        now.position must be > 0L
      }, 30.seconds, 50.millis)
      awaitAssert(builds(built).building.map(_.position.position).getOrElse(0L) must be > 0L, 30.seconds, 50.millis)

      And("once it switched, no build runs")
      switchedTo(built, 1)
      status() mustBe BuildStatus.NoBuild
      node.stop()
    }

    Scenario("a build begun at run time with ServeStale leaves the active build unchanged until the switch, as one begun at a start does (F153)") {
      Given("build 1 live, serving stale while it is built again")
      var supervisor: ActorRef = null
      val node = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        supervisor = notesProjection(projections, "m4p-stale", 1, "m4p_stale", whileBuilding = ServeStale, buildDelayMillis = 30); Seq(supervisor)
      })
      val note = node.create("note", "one")
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
      (1 to 100).foreach(i => node.create("filler " + i))

      When("a rebuild starts at run time, and the note changes meanwhile")
      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds).build mustBe 2
      awaitAssert({ // the active build leaves the bus once the new one is confirmed there (C3)
        val probe = node.create("does the active build take it?")
        Thread.sleep(200)
        linesOf(supervisor, probe) mustBe None
      }, 10.seconds)
      node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two"))

      Then("the active build does not take the change while the new one builds")
      Thread.sleep(1000)
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one")))
      builds(supervisor).building.map(_.number) mustBe Some(2)

      And("the new build has it once it took over")
      switchedTo(supervisor, 2)
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one", "two"))), 10.seconds)
      node.stop()
    }

    // F282: as the book does it, only the new version serves stale while it is built; the version rolled back to does not.
    Scenario("F202 after a rollback abandons a build that the active one served unchanged for, the active one catches up") {
      Given("version 1 live, serving stale while version 2 is built, and a note changed meanwhile")
      var v1: ActorRef = null
      val first = new Node()(projections => { v1 = notesProjection(projections, "m4p-rollback", 1, "m4p_rollback"); Seq(v1) })
      val note = first.create("note", "one")
      switchedTo(v1, 1)
      awaitAssert(linesOf(v1, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
      (1 to 100).foreach(i => first.create("filler " + i))
      first.stop()
      var v2: ActorRef = null
      val second = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        v2 = notesProjection(projections, "m4p-rollback", 2, "m4p_rollback", whileBuilding = ServeStale, buildDelayMillis = 30); Seq(v2)
      })
      awaitAssert(builds(v2).building.map(_.number) mustBe Some(2), 10.seconds)
      second.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two"))
      Thread.sleep(500)
      linesOf(v2, note) mustBe Some(NoteLines("note", Vector("one"))) // served unchanged
      second.stop()

      When("the code goes back to version 1")
      var back: ActorRef = null
      val third = new Node()(projections => { back = notesProjection(projections, "m4p-rollback", 1, "m4p_rollback"); Seq(back) })

      Then("version 1 serves, with the change it missed")
      awaitAssert(linesOf(back, note) mustBe Some(NoteLines("note", Vector("one", "two"))), 20.seconds)
      third.stop()
    }

    Scenario("C4 a catch-up that a stop interrupted runs at the next start, and its mark leaves the registry") {
      Given("a note changed while version 1 served unchanged for the build of version 2")
      val note = staleBuildOf("m4p-owed", "m4p_owed")((node, note) => node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two")))
      And("a rollback that stopped after it abandoned the build, before the active build caught up")
      registry.setPendingTarget("m4p-owed", Some("catch-up"))
      registry.abandon("m4p-owed", 2)

      When("version 1 starts again")
      var back: ActorRef = null
      val third = new Node()(projections => { back = notesProjection(projections, "m4p-owed", 1, "m4p_owed"); Seq(back) })

      Then("it catches up, and owes nothing more")
      awaitAssert(linesOf(back, note) mustBe Some(NoteLines("note", Vector("one", "two"))), 20.seconds)
      awaitAssert(registry.projection("m4p-owed").flatMap(_.pendingTarget) mustBe None, 10.seconds)
      third.stop()
    }

    Scenario("a refused deletion sweep remains visible across restart until a full replacement") {
      val name = "m4p-refused-delete"
      val table = "m4p_refused_delete"
      val note = staleBuildOf(name, table) { (node, id) =>
        node.send(EraseBuildNote(userId, id, AggregateVersion(2)))
        awaitAssert(eventStore.storedVersion(id) mustBe None, 20.seconds)
      }
      def start(p: Projections) = Seq(p.start[ManagedNotes](name, 1, name + "-" + systems) { b =>
        new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](b.documentStore(table), mpjsons,
          new NoopDocumentStoreCache), shout = false, resetFailure = _ => Some(new UnsupportedOperationException("no clearForRebuild")))
      })
      for (attempt <- 1 to 2) {
        val back = new Node()(start)
        val ref = back.supervisors.head
        try {
          awaitAssert(builds(ref).activeWork.collect { case ActiveWork.ReplacementRequired(why) => why }
            .exists(_.contains("built again")) mustBe true, 10.seconds)
          registry.projection(name).flatMap(_.pendingTarget).get must include("catch-up")
          ref.askFor[PurgeCheckAnswer](PurgeCheck(SpaceId(0)), 5.seconds).refusal.get must include("built again")
          if (attempt == 2) {
            ref.askFor[Any](RebuildProjection, 5.seconds) mustBe a[RebuildStarted]
            Iterator.continually(builds(ref)).takeWhile(_.active.exists(_.number == 1)).filter(_.building.isDefined).foreach { during =>
              during.activeWork mustBe None // F405: nobody has to ask for what is being done
              val purge = ref.askFor[PurgeCheckAnswer](PurgeCheck(SpaceId(0)), 5.seconds)
              if (builds(ref).active.exists(_.number == 1)) purge.refusal must not be empty // and it is safe meanwhile
            }
            awaitAssert(linesOf(ref, note) mustBe None, 20.seconds)
            awaitAssert(registry.projection(name).flatMap(_.pendingTarget) mustBe None, 10.seconds)
          }
        } finally back.stop()
      }
    }

    Scenario("F311 after a rollback, a note deleted for good while the active build served unchanged leaves it") {
      Given("a note erased while version 1 served unchanged for the build of version 2")
      var kept: AggregateId = null
      val note = staleBuildOf("m4p-erased", "m4p_erased") { (node, note) =>
        kept = node.create("kept", "stays")
        node.send(EraseBuildNote(userId, note, AggregateVersion(2)))
        awaitAssert(eventStore.storedVersion(note) mustBe None, 20.seconds)
      }

      When("the code goes back to version 1")
      var back: ActorRef = null
      val third = new Node()(projections => { back = notesProjection(projections, "m4p-erased", 1, "m4p_erased"); Seq(back) })

      Then("version 1 no longer has the note, and has the one made meanwhile")
      awaitAssert(linesOf(back, kept) mustBe Some(NoteLines("kept", Vector("stays"))), 20.seconds)
      awaitAssert(linesOf(back, note) mustBe None, 20.seconds)
      third.stop()
    }

    Scenario("F369 a catch-up whose projection starts again meanwhile runs again") {
      Given("two notes erased while version 1 served unchanged for the build of version 2, and a rollback")
      val note = staleBuildOf("m4p-sweep-stops", "m4p_sweep_stops") { (node, note) =>
        val second = node.create("second", "x")
        Seq(note, second).foreach(id => node.send(EraseBuildNote(userId, id, AggregateVersion(2))))
        Seq(note, second).foreach(id => awaitAssert(eventStore.storedVersion(id) mustBe None, 20.seconds))
      }

      When("version 1's instance stops as its catch-up forgets the first of the aggregates that are gone")
      val stops = new java.util.concurrent.atomic.AtomicInteger(1)
      storeVersion("projection:m4p-sweep-stops_v1", note.asLong + 1000000000L, 1) // one more that the store does not have
      var back: ActorRef = null
      val third = new Node()(projections => {
        back = projections.start[ManagedNotes]("m4p-sweep-stops", 1, "m4p-sweep-stops-" + systems) { build =>
          lazy val notes: ManagedNotes = new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_sweep_stops"), mpjsons,
            new NoopDocumentStoreCache), shout = false, resetFailure = _ => { if (stops.getAndDecrement() > 0) system.stop(notes.self); None })
          notes
        }
        Seq(back)
      })

      Then("the catch-up runs again, and ends")
      awaitAssert(stops.get must be <= 0, 20.seconds)
      awaitAssert(registry.projection("m4p-sweep-stops").flatMap(_.pendingTarget) mustBe None, 20.seconds)
      awaitAssert(linesOf(back, note) mustBe None, 10.seconds)
      third.stop()
    }

    Scenario("F313 a purge is refused while the active build catches up") {
      Given("a catch-up owed after a rollback")
      staleBuildOf("m4p-purge-wait", "m4p_purge_wait")((node, note) => node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "two")))
      registry.setPendingTarget("m4p-purge-wait", Some("catch-up"))
      registry.abandon("m4p-purge-wait", 2)

      When("a purge asks the projection while it catches up")
      var back: ActorRef = null
      val third = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        back = notesProjection(projections, "m4p-purge-wait", 1, "m4p_purge_wait"); Seq(back)
      })
      val answer = back.askFor[PurgeCheckAnswer](PurgeCheck(SpaceId(0)), 10.seconds)

      Then("it is refused, and allowed once the catch-up ended")
      answer.refusal.getOrElse("") must include("catching up")
      builds(back).activeWork mustBe Some(ActiveWork.CatchingUp(None)) // O1: up to date only once it ended
      awaitAssert(builds(back).activeWork mustBe None, 20.seconds)
      awaitAssert(back.askFor[PurgeCheckAnswer](PurgeCheck(SpaceId(0)), 5.seconds).refusal mustBe None, 20.seconds)
      third.stop()
    }

    Scenario("a projection 0.12 built is adopted with its tables and subscription rows, not built again (D81)") {
      Given("a projection run unmanaged, as by 0.12, with its version recorded by the 0.12 rebuild")
      val legacyStore = new PostgresDocumentStore[NoteLines]("m4p_legacy", mpjsons, new NoopDocumentStoreCache)
      val unmanaged = system.actorOf(Props(new LegacyNotes(subscriptions, legacyStore)).withDispatcher(BlockingDispatcher.projections))
      val old = new Node()(_ => Seq(unmanaged))
      val note = old.create("legacy", "kept")
      awaitAssert(legacyStore.getDocument(note.asLong).map(_.document) mustBe Some(NoteLines("legacy", Vector("kept"))), 10.seconds)
      old.stop()
      system.stop(unmanaged)
      DB.autoCommit { implicit s => // as the 0.12 rebuild recorded the versions it built
        sql"CREATE TABLE IF NOT EXISTS components_versions (component_name VARCHAR(255) NOT NULL, component_type SMALLINT NOT NULL, component_version INT NOT NULL)".execute()
        sql"INSERT INTO components_versions VALUES ('m4p-legacy', 2, 1)".update()
      }

      Then("a plan builds it only for another version (O4)")
      def plan(version: Int) = UpdatePlan.read(Seq(ProjectionCode("m4p-legacy", version, classOf[LegacyNotes].getName)), Map.empty).map(_.reason)
      plan(1) mustBe empty
      plan(2) mustBe Seq(BuildReason.OtherVersion(1))

      When("it starts managed, at the same version")
      var adopted: ActorRef = null
      val node = new Node()(projections => {
        adopted = projections.start[LegacyNotes]("m4p-legacy", 1, "m4p-legacy-" + systems) { build =>
          new LegacyNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_legacy"), mpjsons, new NoopDocumentStoreCache))
        }
        Seq(adopted)
      })

      Then("build 0 serves its table and goes on from its versions; no build runs")
      awaitAssert(builds(adopted).active.map(b => (b.number, b.suffix, b.subscriber)) mustBe Some((0, "", classOf[LegacyNotes].getName)), 10.seconds)
      builds(adopted).building mustBe None
      linesOf(adopted, note) mustBe Some(NoteLines("legacy", Vector("kept")))
      node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "more"))
      awaitAssert(linesOf(adopted, note) mustBe Some(NoteLines("legacy", Vector("kept", "more"))), 10.seconds)
      node.stop()
    }

    Scenario("F353 the tables of a projection's stores that no build records are dropped, where something shows they were its own") {
      Given("tables named after a projection's store that no build records: 0.12's, and builds' a reset registry forgot")
      DB.autoCommit { implicit s =>
        Seq("m4p_orphans", "m4p_orphans_v1_b7", "m4p_orphans_v8", "m4p_orphans_v9", "m4p_orphans_extra", "m4p_orphansx")
          .foreach(t => SQL("CREATE TABLE projection_" + t + " (id BIGINT)").execute.apply())
        sql"CREATE SEQUENCE sequence_m4p_orphans".execute()
        sql"CREATE SEQUENCE sequence_m4p_orphans_v1_b7".execute()
        // build 7's holds rows, and its versions are stored; version 8's holds rows, and nothing says whose; version 9's is empty
        Seq("m4p_orphans_v1_b7", "m4p_orphans_v8").foreach(t => SQL("INSERT INTO projection_" + t + " VALUES (1)").update.apply())
      }
      storeVersion("projection:m4p-orphans_v1_b7", 1, 3)

      When("the projection starts with its first build")
      var supervisor: ActorRef = null
      val first = new Node()(projections => {
        supervisor = notesProjection(projections, "m4p-orphans", 1, "m4p_orphans")
        Seq(supervisor)
      })
      val note = first.create("orphans", "one")
      switchedTo(supervisor, 1)

      Then("the forgotten builds' tables are dropped: the one whose versions are stored, with its sequence and those versions, and the empty one")
      awaitAssert({
        tableExists("projection_m4p_orphans_v1_b7") mustBe false
        tableExists("sequence_m4p_orphans_v1_b7") mustBe false
        tableExists("projection_m4p_orphans_v9") mustBe false
        subscriptions.hasSubscriptions("projection:m4p-orphans_v1_b7") mustBe false
      }, 10.seconds)
      And("the one that holds rows without a trace of a build stays, as do the projection's own table and other names")
      Seq("projection_m4p_orphans_v8", "projection_m4p_orphans_v1", "projection_m4p_orphans_extra", "projection_m4p_orphansx")
        .foreach(t => (t, tableExists(t)) mustBe ((t, true)))
      registry.orphans("m4p-orphans").map(_.objectName).toSet mustBe Set("projection_m4p_orphans_v8", "projection_m4p_orphans", "sequence_m4p_orphans")
      And("what stays is said, with its size and why (O1)")
      awaitAssert(builds(supervisor).notDropped.map(n => (n.build, n.objects.toSet, n.why.isInstanceOf[StaysBecause.NotKnownAsIts])).toSet mustBe
        Set((None, Set("projection_m4p_orphans_v8"), true), (None, Set("projection_m4p_orphans", "sequence_m4p_orphans"), true)), 10.seconds)
      builds(supervisor).notDropped.map(_.bytes).max must be > 0L
      And("0.12's names stay, as 0.12 left no trace of the projection: they may be another's")
      tableExists("projection_m4p_orphans") mustBe true
      tableExists("sequence_m4p_orphans") mustBe true
      first.stop()

      When("it starts again where 0.12 recorded the projection's version, as when it was built anew instead of adopted")
      recordedBy012("m4p-orphans", 0)
      val second = new Node()(projections => {
        supervisor = notesProjection(projections, "m4p-orphans", 1, "m4p_orphans")
        Seq(supervisor)
      })

      Then("0.12's table and sequence are dropped too, and build 1 serves on")
      awaitAssert({
        tableExists("projection_m4p_orphans") mustBe false
        tableExists("sequence_m4p_orphans") mustBe false
      }, 10.seconds)
      builds(supervisor).active.map(_.number) mustBe Some(1)
      linesOf(supervisor, note) mustBe Some(NoteLines("orphans", Vector("one")))
      Seq("projection_m4p_orphans_v8", "projection_m4p_orphans_extra", "projection_m4p_orphansx").foreach(t => (t, tableExists(t)) mustBe ((t, true)))
      second.stop()

      When("it starts with the cleanup off")
      DB.autoCommit(implicit s => sql"CREATE TABLE projection_m4p_orphans_v7 (id BIGINT)".execute())
      val third = new Node(dropOrphans = false)(projections => {
        supervisor = notesProjection(projections, "m4p-orphans", 1, "m4p_orphans")
        Seq(supervisor)
      })
      Then("nothing is dropped")
      linesOf(supervisor, note) mustBe Some(NoteLines("orphans", Vector("one")))
      tableExists("projection_m4p_orphans_v7") mustBe true
      third.stop()
    }

    Scenario("F353 a projection's table named as one of the library's is never dropped") {
      Given("a projection 0.12 left a trace of, with a table of its own state whose name, less the build's suffix, is the library's events table")
      recordedBy012("m4p-reserved", 1)
      var supervisor: ActorRef = null
      val node = new Node()(projections => {
        supervisor = projections.start[ManagedNotes]("m4p-reserved", 1, "m4p-reserved-" + systems) { build =>
          build.table("events")
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_reserved"), mpjsons, new NoopDocumentStoreCache), shout = false)
        }
        Seq(supervisor)
      })

      When("it has started, and looked for the tables no build records")
      switchedTo(supervisor, 1)

      Then("the events table is not among them, and the store works on")
      registry.orphans("m4p-reserved") mustBe Nil
      tableExists("events") mustBe true
      val note = node.create("reserved", "one")
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("reserved", Vector("one"))), 10.seconds)
      node.stop()
    }

    Scenario("F354 a build starts empty where a build the registry forgot left a table and versions under its name") {
      Given("a projection that serves, and what a forgotten build 2 of its version left: a table of other lines, and the versions of every note")
      var supervisor: ActorRef = null
      val node = new Node()(projections => {
        supervisor = notesProjection(projections, "m4p-clean", 1, "m4p_clean")
        Seq(supervisor)
      })
      val note = node.create("clean", "one")
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("clean", Vector("one"))), 10.seconds)
      DB.autoCommit { implicit s =>
        sql"CREATE TABLE projection_m4p_clean_v1_b2 AS SELECT * FROM projection_m4p_clean_v1".execute()
        sql"""UPDATE projection_m4p_clean_v1_b2 SET document = '{"title":"stale","lines":[]}'::jsonb""".update()
      }
      copyVersions("projection:m4p-clean_v1", "projection:m4p-clean_v1_b2")
      subscriptions.hasSubscriptions("projection:m4p-clean_v1_b2") mustBe true

      When("the projection is rebuilt: build 2 of the same version gets that name")
      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      switchedTo(supervisor, 2)

      Then("build 2 serves every note as the store has it")
      builds(supervisor).active.map(_.suffix) mustBe Some("_v1_b2")
      linesOf(supervisor, note) mustBe Some(NoteLines("clean", Vector("one")))
      node.stop()
    }

    Scenario("F355 a projection 0.12 recorded, whose class has no subscriptions stored, is built from the store instead of adopted") {
      Given("0.12's version of a projection and its table, of lines that are not the store's, but no subscriptions of its class: it was renamed since")
      val before = new Node()(_ => Nil)
      val note = before.create("renamed", "one")
      before.stop()
      val legacyStore = new PostgresDocumentStore[NoteLines]("m4p_renamed", mpjsons, new NoopDocumentStoreCache)
      DB.autoCommit(implicit s => legacyStore.insertDocument(0, note.asLong, NoteLines("stale", Vector())))
      recordedBy012("m4p-renamed", 1)
      subscriptions.hasSubscriptions(classOf[RenamedNotes].getName) mustBe false

      When("it starts managed, at the version 0.12 recorded")
      var supervisor: ActorRef = null
      val node = new Node()(projections => {
        supervisor = projections.start[RenamedNotes]("m4p-renamed", 1, "m4p-renamed-" + systems) { build =>
          new RenamedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_renamed"), mpjsons, new NoopDocumentStoreCache))
        }
        Seq(supervisor)
      })

      Then("it is built from the store, in tables of its own, and serves the store's lines")
      switchedTo(supervisor, 1)
      builds(supervisor).active.map(_.suffix) mustBe Some("_v1")
      linesOf(supervisor, note) mustBe Some(NoteLines("renamed", Vector("one")))
      And("0.12's table, which nothing reads, is dropped")
      awaitAssert(tableExists("projection_m4p_renamed") mustBe false, 10.seconds)
      node.stop()
    }

    Scenario("push subscriptions move to the new build at the switch") {
      Given("a subscriber of a projection that is rebuilt on request")
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-push", 1, "m4p_push"); Seq(supervisor) })
      val note = node.create("pushed", "a")
      switchedTo(supervisor, 1)
      val listener = TestProbe()
      supervisor ! SubscribeToNotes("subscription", listener.ref)
      listener.expectMsg(5.seconds, SubscribedForProjectionUpdates("subscription"))

      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      switchedTo(supervisor, 2)

      Then("an update after the switch reaches it from the new build")
      node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "b"))
      listener.fishForSpecificMessage(10.seconds) { case SubscriptionUpdated("subscription", NoteLines("pushed", Vector("a", "b"))) => () }
      node.stop()
    }

    Scenario("F406 a subscriber gets what is committed while a bus is late to let the replaced build go, before what comes after it") {
      Given("a subscriber of a projection asked by two buses, of which one confirms no removal")
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-push-late", 1, "m4p_push_late"); Seq(supervisor) })
      val note = node.create("late", "a")
      switchedTo(supervisor, 1)
      val lateBus = TestProbe()
      lateBus.send(supervisor, EventsBusActor.GetSubscriptionRequests(supervisor))
      lateBus.fishForSpecificMessage(10.seconds) { case _: EventsBusActor.SubscriptionRequests => () }
      val listener = TestProbe()
      supervisor ! SubscribeToNotes("subscription", listener.ref)
      listener.expectMsg(5.seconds, SubscribedForProjectionUpdates("subscription"))

      When("it is built again and switched, and a line is added")
      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      val fresh = lateBus.fishForSpecificMessage(10.seconds) { case EventsBusActor.AddSubscriptions(requests, _) => requests.map(_.subscriber).distinct }
      lateBus.reply(EventsBusActor.SubscriptionsAdded(fresh))
      switchedTo(supervisor, 2)
      val old = lateBus.fishForSpecificMessage(10.seconds) { case EventsBusActor.RemoveOnceAnswered(subscriber) => subscriber }
      Thread.sleep(500) // the node's own bus let the old build go
      node.send(AddBuildNoteLine(userId, note, AggregateVersion(2), "b"))
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("late", Vector("a", "b"))), 10.seconds)

      Then("the subscriber gets it once the late bus let the old build go, and the next one after it")
      listener.expectNoMessage(300.millis) // the old build may still have an earlier one for it
      lateBus.send(supervisor, EventsBusActor.SubscriberRemoved(old))
      listener.expectMsg(5.seconds, SubscriptionUpdated("subscription", NoteLines("late", Vector("a", "b"))))
      node.send(AddBuildNoteLine(userId, note, AggregateVersion(3), "c"))
      listener.expectMsg(5.seconds, SubscriptionUpdated("subscription", NoteLines("late", Vector("a", "b", "c"))))
      node.stop()
    }

    Scenario("F406 a bus that never lets the replaced build go holds its subscribers' updates only for a while, and is told to remove it at once") {
      val runtime = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry, Seq(new BuildNoteContext),
        BuilderSettings(pageSize = 20, chunkEvents = 10), restartAfter = 1.second, handoverWithin = 2.seconds))
      val node = new Node()(_ => Nil)
      val note = node.create("silent", "a")
      val supervisor = notesProjection(runtime, "m4p-push-silent", 1, "m4p_push_silent")
      val bus = TestProbe()
      bus.send(supervisor, EventsBusActor.GetSubscriptionRequests(supervisor))
      bus.fishForSpecificMessage(10.seconds) { case _: EventsBusActor.SubscriptionRequests => () }
      switchedTo(supervisor, 1)
      val listener = TestProbe()
      supervisor ! SubscribeToNotes("subscription", listener.ref)
      listener.expectMsg(5.seconds, SubscribedForProjectionUpdates("subscription"))

      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      val fresh = bus.fishForSpecificMessage(10.seconds) { case EventsBusActor.AddSubscriptions(requests, _) => requests.map(_.subscriber).distinct }
      bus.reply(EventsBusActor.SubscriptionsAdded(fresh))
      val old = bus.fishForSpecificMessage(60.seconds) { case EventsBusActor.RemoveOnceAnswered(subscriber) => subscriber }
      bus.send(fresh.head, AggregateWithType[BuildNote](AggregateType.of[BuildNote], note, AggregateVersion(3), Seq(AggregateVersion(3)),
        Some(BuildNote("silent", Vector("a", "b"), 0))))

      listener.expectNoMessage(1.second)
      listener.expectMsg(5.seconds, SubscriptionUpdated("subscription", NoteLines("silent", Vector("a", "b"))))
      listener.expectMsg(5.seconds, ProjectionSubscriptionsCancelled(List("subscription"))) // F407
      bus.fishForSpecificMessage(5.seconds) { case EventsBusActor.RemoveSubscriber(`old`, false) => () }
      bus.fishForSpecificMessage(5.seconds) { case EventsBusActor.RemoveSubscriber(`old`, false) => () } // again, until it answers
      val watcher = TestProbe()
      watcher.watch(old)
      bus.send(supervisor, EventsBusActor.SubscriberRemoved(old))
      watcher.expectTerminated(old, 5.seconds)
      Singletons.stop(system, supervisor)
      node.stop()
    }

    Scenario("F406 a subscriber gets every update committed while a projection is built again and switched, over and over") {
      var supervisor: ActorRef = null
      val node = new Node(settings = BuilderSettings())(projections => { supervisor = notesProjection(projections, "m4p-push-load", 1, "m4p_push_load"); Seq(supervisor) })
      node.create("first")
      switchedTo(supervisor, 1)
      val received = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
      val listener = system.actorOf(Props(new org.apache.pekko.actor.Actor {
        def receive: Receive = { case SubscriptionUpdated(_, NoteLines(title, _)) => received.add(title) }
      }))
      supervisor ! SubscribeToNotes("subscription", listener)
      supervisor.askFor[Any](GetNoteLines(AggregateId(-1)), 5.seconds) // it is subscribed

      val writing = new java.util.concurrent.atomic.AtomicBoolean(true)
      import system.dispatcher
      val writers = scala.concurrent.Future.sequence((1 to 4).map(w => scala.concurrent.Future(scala.concurrent.blocking {
        var written = Vector.empty[(String, AggregateId)]
        while (writing.get) {
          val title = "note " + w + "-" + written.size
          written :+= title -> node.create(title)
          Thread.sleep(5)
        }
        written
      })))
      try (2 to 6).foreach { build =>
        supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(build)
        switchedTo(supervisor, build)
        Thread.sleep(200)
      } finally writing.set(false)

      val written = scala.concurrent.Await.result(writers, 30.seconds).flatten
      written.size must be > 50
      try awaitAssert(written.map(_._1).filterNot(received.contains) mustBe empty, 10.seconds)
      finally {
        system.stop(listener)
        node.stop()
        // The next builds of the spec's store read every note, some one at a time.
        DB.localTx { implicit session =>
          val ids = written.map(_._2.asLong)
          Seq(sqls"events_to_publish", sqls"events").foreach(table => sql"DELETE FROM $table WHERE aggregate_id IN ($ids)".update())
          sql"DELETE FROM aggregates WHERE id IN ($ids)".update()
        }
      }
    }

    Scenario("with the buses of two nodes (M5), the build replaced at a switch stops only once both removed it") {
      Given("a projection asked by two buses")
      val runtime = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry, Seq(new BuildNoteContext),
        BuilderSettings(pageSize = 20, chunkEvents = 10), restartAfter = 1.second))
      val supervisor = notesProjection(runtime, "m5-two-buses", 1, "m5_two_buses")
      val (busA, busB) = (TestProbe(), TestProbe())
      Seq(busA, busB).foreach { bus =>
        bus.send(supervisor, EventsBusActor.GetSubscriptionRequests(supervisor))
        bus.fishForSpecificMessage(10.seconds) { case EventsBusActor.SubscriptionRequests(_, registered) if registered == supervisor => () }
      }
      switchedTo(supervisor, 1)

      When("it is built again, and one bus does not confirm the new build's subscriptions")
      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      def added(bus: TestProbe): Seq[ActorRef] =
        bus.fishForSpecificMessage(10.seconds) { case EventsBusActor.AddSubscriptions(requests, _) => requests.map(_.subscriber).distinct }
      val fresh = added(busA)
      busA.reply(EventsBusActor.SubscriptionsAdded(fresh))
      added(busB) mustBe fresh

      Then("C3: the add is sent to that bus again, and the build neither starts nor replaces the active one meanwhile")
      added(busB) mustBe fresh
      builds(supervisor).building.map(_.number) mustBe Some(2)
      def waitsForBus() = builds(supervisor).waitsFor mustBe Some(BuildWait.BusConfirmation(Seq(io.reactivecqrs.core.cluster.Members(system).self))) // O1
      waitsForBus()
      supervisor ! RebuildMessages.slotGranted // F391: one asked for before a restart, which came after it
      waitsForBus()
      busA.expectNoMessage(1500.millis) // no switch: the active build is not removed

      When("it confirms, the build runs and switches: both buses are told to remove the build it replaces")
      busB.reply(EventsBusActor.SubscriptionsAdded(fresh))
      val old = busA.fishForSpecificMessage(60.seconds) { case EventsBusActor.RemoveOnceAnswered(subscriber) => subscriber }
      busB.fishForSpecificMessage(10.seconds) { case EventsBusActor.RemoveOnceAnswered(subscriber) => subscriber } mustBe old
      val watcher = TestProbe()
      watcher.watch(old)

      Then("it keeps running while one bus still delivers to it, and stops once the other let it go too")
      busA.send(supervisor, EventsBusActor.SubscriberRemoved(old))
      watcher.expectNoMessage(1.second)
      And("F400: its tables stay as long, though the projection starts again meanwhile")
      system.stop(fresh.head)
      awaitAssert(builds(supervisor).active.map(_.number) mustBe Some(2), 10.seconds)
      Thread.sleep(1500)
      tableExists("projection_m5_two_buses_v1") mustBe true
      busB.send(supervisor, EventsBusActor.SubscriberRemoved(old))
      watcher.expectTerminated(old, 10.seconds)
      awaitAssert(tableExists("projection_m5_two_buses_v1") mustBe false, 10.seconds)
      Singletons.stop(system, supervisor)
    }

    Scenario("a fresh build cannot take another build's table even with different case") {
      val first = registry.startBuild("m4p-owner", 1, Map.empty)
      registry.recordObject(first.name, first.number, "M4P_Owned_v1", sequence = false, fresh = true)
      DB.localTx { implicit session =>
        sql"CREATE TABLE M4P_Owned_v1 (id int)".execute()
        sql"INSERT INTO M4P_Owned_v1 VALUES (1)".update()
      }
      val second = registry.startBuild("m4p-other", 1, Map.empty)
      val claims = Seq("m4p_owned_v1", "M4P_Owned_v1").map { table =>
        scala.util.Try(registry.recordObject(second.name, second.number, table, sequence = false, fresh = true))
      }
      registry.deactivate(second.name) // B5: a build that serves or is being built is not dropped
      registry.drop(second.name, second.number)
      DB.readOnly { implicit session =>
        sql"SELECT id FROM m4p_owned_v1".map(_.int(1)).single().get
      } mustBe 1
      claims.forall(_.failed.toOption.exists(_.isInstanceOf[IllegalStateException])) mustBe true
    }

    Scenario("a registry failure during a context rebuild keeps the active build serving") {
      val name = "m4p-context-offline"
      def start(p: Projections) = Seq(notesProjection(p, name, 1, "m4p_context_offline"))
      val first = new Node()(start)
      switchedTo(first.supervisors.head, 1)
      val id = first.create("existing")
      awaitAssert(linesOf(first.supervisors.head, id).map(_.title) mustBe Some("existing"), 5.seconds, 100.millis)
      first.stop()
      val unavailable = new PostgresProjectionRegistry {
        override def nextBuild(name: String, version: Int): (Int, String) = throw new java.sql.SQLException("unavailable")
      }
      val second = new Node(new BuildNoteContextV2, registryOf = unavailable)(start)
      try {
        linesOf(second.supervisors.head, id).map(_.title) mustBe Some("existing")
        val another = second.create("live")
        awaitAssert(linesOf(second.supervisors.head, another).map(_.title) mustBe Some("live"), 5.seconds, 100.millis)
      } finally second.stop()
    }

    Scenario("a resumed build cannot switch in documents from an older aggregate context") {
      val name = "m4p-resume-context"
      def start(p: Projections) = Seq(notesProjection(p, name, 1, "m4p_resume_context"))
      val first = new Node()(start)
      switchedTo(first.supervisors.head, 1)
      val id = first.create("old")
      awaitAssert(linesOf(first.supervisors.head, id).map(_.title) mustBe Some("old"), 5.seconds, 100.millis)
      first.stop()
      // Recreate the durable state after bulk completion but before a first build switches.
      DB.localTx { implicit session =>
        sql"UPDATE projections SET building_build = active_build WHERE name = $name".update()
      }
      val changed = new BuildNoteContext {
        override val version: Int = 2
        override def eventHandlers = (_, _, note) => {
          case e: BuildNoteCreated => BuildNote("new", Vector(), e.space)
          case _ => note
        }
      }
      val node = new Node(changed)(start)
      try {
        awaitAssert(registry.projection(name).get.building mustBe None, 15.seconds, 100.millis)
        linesOf(node.supervisors.head, id).map(_.title) mustBe Some("new")
        switchedTo(node.supervisors.head, 2)
      } finally node.stop()
    }

    Scenario("a context version bump rebuilds the projections that receive its states, and only them (D63)") {
      Given("a state projection and an events projection of notes, built")
      def started(projections: Projections): Seq[ActorRef] = Seq(
        notesProjection(projections, "m4p-states", 1, "m4p_states"),
        projections.start[ManagedNoteEvents]("m4p-events", 1, "m4p-events-" + systems) { build =>
          new ManagedNoteEvents(subscriptions, new PostgresDocumentStore[NoteLog](build.documentStore("m4p_events"), mpjsons, new NoopDocumentStoreCache))
        })
      var first: Seq[ActorRef] = Nil
      val one = new Node()(projections => { first = started(projections); first })
      one.create("context", "line")
      first.foreach(switchedTo(_, 1))
      one.stop()

      When("the notes' context is at version 2")
      var second: Seq[ActorRef] = Nil
      val two = new Node(new BuildNoteContextV2)(projections => { second = started(projections); second })

      Then("the state projection is built again at its version; the events projection keeps its build")
      switchedTo(second.head, 2)
      registry.projection("m4p-states").get.active.map(b => (b.version, b.contexts.get(classOf[BuildNote].getName.replace('$', '.')))) mustBe Some((1, Some(2)))
      builds(second(1)).active.map(_.number) mustBe Some(1)
      two.stop()
    }

    Scenario("a targeted rebuild of one aggregate changes its document only (D63)") {
      Given("two notes whose documents were damaged")
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-target", 1, "m4p_target"); Seq(supervisor) })
      val (repaired, untouched) = (node.create("repaired", "a"), node.create("untouched", "b"))
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, untouched).isDefined mustBe true, 10.seconds)
      DB.autoCommit(implicit s => sql"""UPDATE projection_m4p_target_v1 SET document = '{"title":"damaged","lines":[]}'""".update())

      When("one of them is rebuilt")
      supervisor.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(repaired)), 30.seconds) mustBe
        AggregatesRebuilt(RebuildTarget.OneAggregate(repaired), 1)

      Then("its document is right again, and the other one is as it was")
      linesOf(supervisor, repaired) mustBe Some(NoteLines("repaired", Vector("a")))
      linesOf(supervisor, untouched) mustBe Some(NoteLines("damaged", Vector()))
      registry.projection("m4p-target").flatMap(_.pendingTarget) mustBe None
      node.stop()
    }

    Scenario("F281 a rebuild of one aggregate during a first build that serves stale leaves the projection taking events") {
      Given("notes stored before the projection, and its first build at work, past the first two")
      val writer = new Node()(_ => Nil)
      val (changed, deleted) = (writer.create("changed", "one"), writer.create("deleted", "x"))
      (1 to 100).foreach(i => writer.create("stale filler " + i))
      writer.stop()
      var supervisor: ActorRef = null
      val node = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        supervisor = projections.start[ManagedNotes]("m4p-first-stale", 1, "m4p-first-stale-" + systems, ServeStale) { build =>
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_first_stale"), mpjsons, new NoopDocumentStoreCache),
            shout = false, building = note => if (note.title.startsWith("stale filler")) Thread.sleep(30)) // the notes of other scenarios take no time
        }
        Seq(supervisor)
      })
      awaitAssert(linesOf(supervisor, deleted).isDefined mustBe true, 30.seconds, 20.millis)

      When("one of them is rebuilt meanwhile")
      supervisor.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(changed)), 30.seconds)
      builds(supervisor).building.map(_.number) mustBe Some(1)

      Then("once it is built, a change and a deletion arrive")
      switchedTo(supervisor, 1)
      node.send(DeleteBuildNote(userId, deleted, AggregateVersion(2)))
      awaitAssert(linesOf(supervisor, deleted) mustBe None, 10.seconds)
      node.send(AddBuildNoteLine(userId, changed, AggregateVersion(2), "two"))
      awaitAssert(linesOf(supervisor, changed) mustBe Some(NoteLines("changed", Vector("one", "two"))), 10.seconds)
      node.stop()
    }

    Scenario("F283 a build whose reset for an erasure fails once clears and rebuilds the aggregate before it switches in") {
      val failures = new java.util.concurrent.atomic.AtomicInteger(1)
      val (node, supervisor, note) = erasedDuringBuild("m4p-reset-once", "m4p_reset_once",
        _ => if (failures.getAndDecrement() > 0) Some(new java.sql.SQLException("connection reset", "08006")) else None)

      switchedTo(supervisor, 2)
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("erased")))
      registry.projection("m4p-reset-once").flatMap(_.pendingTarget) mustBe None
      node.stop()
    }

    Scenario("F283 a build whose reset keeps failing does not switch in, and its status says why") {
      val failing = new java.util.concurrent.atomic.AtomicBoolean(true)
      val (node, supervisor, note) = erasedDuringBuild("m4p-reset-fails", "m4p_reset_fails",
        _ => if (failing.get()) Some(new IllegalStateException("the store refuses")) else None)

      Then("the active build serves on, without the erased value, and it is said what the new one waits for (O1)")
      awaitAssert(builds(supervisor).waitsFor match {
        case Some(BuildWait.TargetedRebuilds(1, Some(failure))) => failure must include("the store refuses")
        case other => fail("it waits for " + other)
      }, 60.seconds)
      val since = builds(supervisor).waitsSince
      since mustBe defined
      Thread.sleep(2500)
      builds(supervisor).building.map(_.number) mustBe Some(2)
      builds(supervisor).waitsSince mustBe since // the same wait goes on
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("erased")))

      And("it switches in once its reset succeeds")
      failing.set(false)
      switchedTo(supervisor, 2)
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("erased")))
      node.stop()
    }

    Scenario("F369 a build whose instance stops while it rebuilds an aggregate for an erasure starts again, does it, and switches in") {
      val stops = new java.util.concurrent.atomic.AtomicInteger(1)
      val (node, supervisor, note) = erasedDuringBuild("m4p-reset-stops", "m4p_reset_stops",
        instance => { if (stops.getAndDecrement() > 0) system.stop(instance); None })

      switchedTo(supervisor, 2)
      stops.get must be < 0 // reset again
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("erased")))
      node.stop()
    }

    Scenario("F367 an erasure during a first build is not undone by what the build read before it") {
      Given("a first build that read a page of notes, and waits in the first of them")
      val (reached, goOn, staleApplied) = (new java.util.concurrent.CountDownLatch(1), new java.util.concurrent.CountDownLatch(1), new java.util.concurrent.CountDownLatch(1))
      val writer = new Node()(_ => Nil)
      writer.create("gate")
      (1 to 30).foreach(i => writer.create("filler " + i))
      val note = writer.create("erased meanwhile", "secret")
      writer.stop()
      var supervisor: ActorRef = null
      val node = new Node(settings = BuilderSettings(pageSize = 100000, chunkEvents = 1), storeOf = new WaitingForStale(mpjsons, typesNamesState, staleApplied))(projections => {
        supervisor = projections.start[ManagedNotes]("m4p-first-erased", 1, "m4p-first-erased-" + systems) { build =>
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_first_erased"), mpjsons, new NoopDocumentStoreCache), shout = false,
            building = n => {
              if (n.title == "gate") { reached.countDown(); goOn.await(30, java.util.concurrent.TimeUnit.SECONDS) }
              if (n.lines.contains("secret") && n.title == "erased meanwhile") staleApplied.countDown()
            })
        }
        Seq(supervisor)
      })
      reached.await(30, java.util.concurrent.TimeUnit.SECONDS) mustBe true

      When("a note of that page is rewritten and rebuilt, and the build goes on")
      DB.autoCommit(implicit s => sql"UPDATE events SET event = replace(event, 'secret', 'nothing') WHERE aggregate_id = ${note.asLong}".update()) must be > 0
      val asker = TestProbe()
      asker.send(supervisor, RebuildAggregates(RebuildTarget.OneAggregate(note)))
      goOn.countDown()

      Then("the projection has the note as it is stored")
      asker.expectMsgType[AggregatesRebuilt](60.seconds)
      switchedTo(supervisor, 1)
      staleApplied.getCount mustBe 0L // the old one did come
      linesOf(supervisor, note) mustBe Some(NoteLines("erased meanwhile", Vector("nothing")))
      node.stop()
    }

    Scenario("F368 a build does not switch in on the word of a builder that is not its own") {
      val writer = new Node()(_ => Nil)
      val last = (1 to 60).map(i => writer.create("filler " + i)).last
      writer.stop()
      var supervisor: ActorRef = null
      val node = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        supervisor = notesProjection(projections, "m4p-stray", 1, "m4p_stray", buildDelayMillis = 20); Seq(supervisor)
      })
      awaitAssert(builds(supervisor).building.map(_.number) mustBe Some(1), 10.seconds)
      supervisor ! BuildCaughtUp
      Thread.sleep(300)
      builds(supervisor).building.map(_.number) mustBe Some(1)
      switchedTo(supervisor, 1)
      linesOf(supervisor, last) mustBe Some(NoteLines("filler 60", Vector()))
      node.stop()
    }

    Scenario("F386 while the active build serves unchanged, a rebuild clears the aggregate from it and leaves the rest to the new build") {
      var v1: ActorRef = null
      val first = new Node()(projections => { v1 = notesProjection(projections, "m4p-cleared", 1, "m4p_cleared"); Seq(v1) })
      val note = first.create("note", "one")
      switchedTo(v1, 1)
      awaitAssert(linesOf(v1, note).isDefined mustBe true, 10.seconds)
      first.stop()
      var v2: ActorRef = null
      val second = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        v2 = notesProjection(projections, "m4p-cleared", 2, "m4p_cleared", whileBuilding = ServeStale, buildDelayMillis = 10); Seq(v2)
      })
      awaitAssert(builds(v2).building.map(_.number) mustBe Some(2), 10.seconds)
      v2.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(note)), 10.seconds)
      linesOf(v2, note) mustBe None // version 2's document would not fit version 1's table
      switchedTo(v2, 2)
      linesOf(v2, note) mustBe Some(NoteLines("note", Vector("ONE")))
      second.stop()
    }

    Scenario("F370 a rebuild that a stop interrupted is not lost when the registry cannot be read at the start") {
      val (node, supervisor, note, other) = damagedWithPending("m4p-unread-jobs", "m4p_unread_jobs", registryOf = new FailingReadRegistry(2), failure = (_, _) => None)
      supervisor.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(other)), 10.seconds) // it saves the jobs it knows
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
      awaitAssert(registry.projection("m4p-unread-jobs").flatMap(_.pendingTarget) mustBe None, 10.seconds)
      node.stop()
    }

    Scenario("F371 a rebuild that a stop interrupted is tried again when its reset fails, as no one is left to be told") {
      val failures = new java.util.concurrent.atomic.AtomicInteger(1)
      val (node, supervisor, note, _) = damagedWithPending("m4p-pending-fails", "m4p_pending_fails", registryOf = registry,
        failure = (_, _) => if (failures.getAndDecrement() > 0) Some(new IllegalStateException("the store refuses")) else None)
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
      node.stop()
    }

    Scenario("F388 a rebuild asked for while the active build catches up is done once a new build ended the catch-up") {
      val (held, build, asker) = (new HeldSweep(mpjsons, typesNamesState), new java.util.concurrent.CountDownLatch(1), TestProbe())
      val (node, supervisor, note) = builtDuringCatchUp("m4p-caught", "m4p_caught", held, build, asker)()
      build.countDown()
      asker.expectMsg(60.seconds, AggregatesRebuilt(RebuildTarget.OneAggregate(note), 1))
      switchedTo(supervisor, 2)
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one")))
      held.goOn.countDown()
      node.stop()
    }

    Scenario("F388 a rebuild asked for while the active build catches up is done once the catch-up ended beside a new build") {
      val (held, build, asker) = (new HeldSweep(mpjsons, typesNamesState), new java.util.concurrent.CountDownLatch(1), TestProbe())
      val (node, supervisor, note) = builtDuringCatchUp("m4p-swept", "m4p_swept", held, build, asker)()
      asker.expectNoMessage(500.millis)
      held.goOn.countDown()
      asker.expectMsg(20.seconds, AggregatesRebuilt(RebuildTarget.OneAggregate(note), 1))
      builds(supervisor).building.map(_.number) mustBe Some(2)
      build.countDown()
      switchedTo(supervisor, 2)
      node.stop()
    }

    Scenario("F392 a catch-up keeps its turn while a new build runs beside it") {
      val (held, build, asker) = (new HeldSweep(mpjsons, typesNamesState), new java.util.concurrent.CountDownLatch(1), TestProbe())
      var other: ActorRef = null
      val (node, supervisor, _) = builtDuringCatchUp("m4p-turn-kept", "m4p_turn_kept", held, build, asker, repairsAtOnce = 1) { projections =>
        other = notesProjection(projections, "m4p-turn-other", 1, "m4p_turn_other")
        Seq(other)
      }
      switchedTo(other, 1)
      val (wide, second) = (RebuildTarget.OneSpace(SpaceId(91)), TestProbe())
      second.send(other, RebuildAggregates(wide))
      second.expectNoMessage(1.second)
      builds(other).activeWork mustBe Some(ActiveWork.RebuildingPart(wide, 0, None, waitsTurn = true))
      held.goOn.countDown()
      second.expectMsgType[AggregatesRebuilt](20.seconds)
      build.countDown()
      switchedTo(supervisor, 2)
      node.stop()
    }

    Scenario("F389 a build replaced while it cleared an aggregate leaves no rebuild behind that others wait for") {
      Given("a rebuild in version 1, which a stop interrupted, and version 2, which is built beside it")
      var v1: ActorRef = null
      val first = new Node()(projections => { v1 = notesProjection(projections, "m4p-late-reset", 1, "m4p_late_reset"); Seq(v1) })
      val (note, other) = (first.create("note", "one"), first.create("other", "two"))
      switchedTo(v1, 1)
      first.stop()
      registry.setPendingTarget("m4p-late-reset", Some("aggregate:" + note.asLong))
      val switched = new java.util.concurrent.CountDownLatch(1)
      var v2: ActorRef = null
      val second = new Node()(projections => {
        v2 = projections.start[ManagedNotes]("m4p-late-reset", 2, "m4p-late-reset-" + systems) { build =>
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("m4p_late_reset"), mpjsons, new NoopDocumentStoreCache),
            shout = false, resetFailure = _ => if (build.number == 1) {
              switched.await(60, java.util.concurrent.TimeUnit.SECONDS)
              Some(new IllegalStateException("the store refuses"))
            } else None)
        }
        Seq(v2)
      })
      switchedTo(v2, 2)
      When("the reset fails in version 1 once version 2 serves")
      switched.countDown()
      Then("version 2 does what it is asked, and nothing is left to do")
      v2.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(other)), 10.seconds).aggregates mustBe 1
      builds(v2).activeWork mustBe None
      registry.projection("m4p-late-reset").flatMap(_.pendingTarget) mustBe None
      second.stop()
    }

    Scenario("F389 a first build that switches in while an aggregate of it is rebuilt goes on with that rebuild") {
      Given("a first build and the rebuild of a note, both interrupted by a stop")
      val table = "m4p_first_part"
      val writer = new Node()(_ => Nil)
      val note = writer.create("note", "one")
      (1 to 20).foreach(i => writer.create("filler " + i))
      writer.stop()
      var supervisor: ActorRef = null
      val first = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1))(projections => {
        supervisor = notesProjection(projections, "m4p-first-part", 1, table, buildDelayMillis = 20); Seq(supervisor)
      })
      awaitAssert(builds(supervisor).building.map(_.number) mustBe Some(1), 10.seconds)
      first.stop()
      registry.setPendingTarget("m4p-first-part", Some("aggregate:" + note.asLong))

      When("the build switches in while the note's builder has read nothing yet")
      val goOn = new java.util.concurrent.CountDownLatch(1)
      val second = new Node(storeOf = new WaitingForStale(mpjsons, typesNamesState, goOn))(projections => {
        supervisor = notesProjection(projections, "m4p-first-part", 1, table); Seq(supervisor)
      })
      switchedTo(supervisor, 1)
      builds(supervisor).activeWork mustBe Some(ActiveWork.RebuildingPart(RebuildTarget.OneAggregate(note), 0, None))
      goOn.countDown()

      Then("the note is there once it is done")
      awaitAssert(builds(supervisor).activeWork mustBe None, 15.seconds)
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one")))
      second.stop()
    }

    Scenario("F390 a rebuild that cannot be done lets the others past it, and a new build does away with it") {
      var refused = Option.empty[RebuildTarget]
      val (node, supervisor, note, other) = damagedWithPending("m4p-never", "m4p_never", registryOf = registry, failure = (_, target) => {
        if (refused.isEmpty) refused = Some(target) // the one that a stop interrupted, which comes first
        if (refused.contains(target)) Some(new IllegalStateException("the store refuses")) else None
      })
      supervisor.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(other)), 10.seconds).aggregates mustBe 1
      linesOf(supervisor, other) mustBe Some(NoteLines("other", Vector("two")))
      awaitAssert(builds(supervisor).activeWork must matchPattern { case Some(ActiveWork.RebuildingPart(RebuildTarget.OneAggregate(`note`), 0, Some(_), _)) => }, 5.seconds)
      linesOf(supervisor, note).map(_.title) mustBe Some("damaged")

      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      switchedTo(supervisor, 2)
      builds(supervisor).activeWork mustBe None
      registry.projection("m4p-never").flatMap(_.pendingTarget) mustBe None
      linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one")))
      node.stop()
    }

    Scenario("F393 a rebuild accepted while the registry cannot be read is done though the projection's instance stops") {
      val unreadable = new UnreadableRegistry
      val stops = new java.util.concurrent.atomic.AtomicInteger(1)
      val (node, supervisor, note, other) = damagedWithPending("m4p-kept-jobs", "m4p_kept_jobs", registryOf = unreadable, failure = (instance, _) => {
        if (stops.getAndDecrement() > 0) { unreadable.unreadable = false; system.stop(instance) }
        None
      })
      supervisor.askFor[RebuildRefused](RebuildAggregates(RebuildTarget.OneAggregate(other)), 10.seconds).reason must include("runs again")
      awaitAssert(linesOf(supervisor, other) mustBe Some(NoteLines("other", Vector("two"))), 10.seconds)
      awaitAssert(linesOf(supervisor, note) mustBe Some(NoteLines("note", Vector("one"))), 10.seconds)
      node.stop()
    }

    Scenario("F394 a build whose start committed, its answer lost, is the one built when it is asked for again") {
      val lossy = new StartAnswerLostRegistry
      var supervisor: ActorRef = null
      val node = new Node(registryOf = lossy)(projections => { supervisor = notesProjection(projections, "m4p-start-lost", 1, "m4p_start_lost"); Seq(supervisor) })
      switchedTo(supervisor, 1)
      lossy.lose.set(true)
      val asker = TestProbe()
      asker.send(supervisor, RebuildProjection)
      asker.expectMsgType[org.apache.pekko.actor.Status.Failure](10.seconds)
      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      switchedTo(supervisor, 2)
      node.stop()
    }

    Scenario("a targeted rebuild of one organization rebuilds its aggregates only, after the space backfill (F49)") {
      Given("notes of two organizations, stored before aggregates had a space")
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-space", 1, "m4p_space"); Seq(supervisor) })
      val (seven, eight) = (node.createIn(7, "seven", "x"), node.createIn(8, "eight", "y"))
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, eight).isDefined mustBe true, 10.seconds)
      DB.autoCommit { implicit s =>
        sql"UPDATE aggregates SET space_id = -1 WHERE id IN (${seven.asLong}, ${eight.asLong})".update()
        sql"""UPDATE projection_m4p_space_v1 SET document = '{"title":"damaged","lines":[]}'""".update()
      }

      When("the backfill gives them their spaces, and organization 7 is rebuilt")
      val backfill = eventStore.backfillSpaces()
      backfill.filled must be >= 2
      DB.readOnly(implicit s => sql"SELECT space_id FROM aggregates WHERE id = ${seven.asLong}".map(_.long(1)).single()) mustBe Some(7L)
      supervisor.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneSpace(io.reactivecqrs.api.id.SpaceId(7))), 30.seconds).aggregates mustBe 1

      Then("only organization 7's document is rebuilt")
      linesOf(supervisor, seven) mustBe Some(NoteLines("seven", Vector("x")))
      linesOf(supervisor, eight) mustBe Some(NoteLines("damaged", Vector()))
      node.stop()
    }

    Scenario("a targeted rebuild keeps an aggregate made while its target is listed (F112)") {
      Given("notes of organization 77, live, and a listing of the organization that waits after its first page")
      val pausing = new PausingListing(mpjsons, typesNamesState)
      var supervisor: ActorRef = null
      val node = new Node(storeOf = pausing)(projections => { supervisor = notesProjection(projections, "m4p-race", 1, "m4p_race"); Seq(supervisor) })
      val first = node.createIn(77, "first", "a")
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, first).isDefined mustBe true, 10.seconds)
      pausing.armed = true
      val requester = TestProbe()
      requester.send(supervisor, RebuildAggregates(RebuildTarget.OneSpace(io.reactivecqrs.api.id.SpaceId(77))))
      pausing.listed.await(10, java.util.concurrent.TimeUnit.SECONDS) mustBe true

      When("a note of the organization is made while the listing waits")
      val made = try {
        val made = node.createIn(77, "made", "b")
        scala.util.Try(awaitAssert(linesOf(supervisor, made).isDefined mustBe true, 2.seconds)) // applied meanwhile, unless the projection lists
        made
      } finally pausing.resume.countDown()

      Then("once the rebuild ends, the note is there with its line, as is the first")
      requester.expectMsgType[AggregatesRebuilt](30.seconds)
      awaitAssert(linesOf(supervisor, made) mustBe Some(NoteLines("made", Vector("b"))), 10.seconds)
      linesOf(supervisor, first) mustBe Some(NoteLines("first", Vector("a")))
      node.stop()
    }

    Scenario("an organization is not rebuilt while aggregates of its types have no space (F49, F112)") {
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-no-space", 1, "m4p_no_space"); Seq(supervisor) })
      val note = node.createIn(5, "five", "x")
      switchedTo(supervisor, 1)
      DB.autoCommit(implicit s => sql"UPDATE aggregates SET space_id = -1 WHERE id = ${note.asLong}".update())
      try {
        supervisor.askFor[RebuildRefused](RebuildAggregates(RebuildTarget.OneSpace(io.reactivecqrs.api.id.SpaceId(5)))).reason must include("backfillSpaces")
      } finally DB.autoCommit(implicit s => sql"UPDATE aggregates SET space_id = 5 WHERE id = ${note.asLong}".update())
      node.stop()
    }

    Scenario("the space backfill asks the host for an aggregate whose first event does not know its space") {
      val node = new Node()(_ => Nil)
      val note = node.create("unknown space", "x")
      DB.autoCommit { implicit s =>
        sql"UPDATE aggregates SET space_id = -1 WHERE id = ${note.asLong}".update()
        sql"""UPDATE events SET event = '{"title":"unknown space","space":-1}' WHERE aggregate_id = ${note.asLong} AND version = 1""".update()
      }

      eventStore.backfillSpaces((_, id, _) => if (id == note) Some(io.reactivecqrs.api.id.SpaceId(42)) else None)

      DB.readOnly(implicit s => sql"SELECT space_id FROM aggregates WHERE id = ${note.asLong}".map(_.long(1)).single()) mustBe Some(42L)
      node.stop()
    }

    Scenario("B4 wide rebuilds in place wait for their turn among the projections; the rebuild of one aggregate does not") {
      val cleared = new java.util.concurrent.CountDownLatch(1)
      var (a, b): (ActorRef, ActorRef) = (null, null)
      def projection(projections: Projections, name: String, table: String, clearing: () => Unit): ActorRef =
        projections.start[ManagedNotes](name, 1, name + "-" + systems) { build =>
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore(table), mpjsons, new NoopDocumentStoreCache), shout = false,
            resetFailure = _ => { clearing(); None })
        }
      val node = new Node(repairsAtOnce = 1)(projections => {
        a = projection(projections, "m4p-wide-a", "m4p_wide_a", () => cleared.await(20, java.util.concurrent.TimeUnit.SECONDS): Unit)
        b = projection(projections, "m4p-wide-b", "m4p_wide_b", () => ())
        Seq(a, b)
      })
      val note = node.createIn(81, "a", "x")
      Seq(a, b).foreach(switchedTo(_, 1))
      Seq(a, b).foreach(p => awaitAssert(linesOf(p, note) mustBe Some(NoteLines("a", Vector("x"))), 10.seconds))

      When("one projection rebuilds an organization, and another is asked to")
      val (first, second) = (TestProbe(), TestProbe())
      val wide = RebuildTarget.OneSpace(SpaceId(81))
      first.send(a, RebuildAggregates(wide))
      awaitAssert(builds(a).activeWork mustBe Some(ActiveWork.RebuildingPart(wide, 0, None)), 5.seconds)
      second.send(b, RebuildAggregates(wide))

      Then("the second waits, says so, and serves what it has; one aggregate is rebuilt at once")
      awaitAssert(builds(b).activeWork mustBe Some(ActiveWork.RebuildingPart(wide, 0, None, waitsTurn = true)), 5.seconds)
      linesOf(b, note) mustBe Some(NoteLines("a", Vector("x")))
      b.askFor[AggregatesRebuilt](RebuildAggregates(RebuildTarget.OneAggregate(note)), 5.seconds).aggregates mustBe 1
      second.expectNoMessage(200.millis)

      And("it has its turn once the first ended")
      cleared.countDown()
      first.expectMsg(10.seconds, AggregatesRebuilt(wide, 1))
      second.expectMsg(10.seconds, AggregatesRebuilt(wide, 1))
      Seq(a, b).foreach(p => builds(p).activeWork mustBe None)
      Seq(a, b).foreach(p => linesOf(p, note) mustBe Some(NoteLines("a", Vector("x"))))
      node.stop()
    }

    Scenario("F373 wide work that fails gives its turn to another projection until it is tried again") {
      val failing = new java.util.concurrent.atomic.AtomicBoolean(true)
      var (a, b): (ActorRef, ActorRef) = (null, null)
      def projection(projections: Projections, name: String, table: String, failure: () => Option[Throwable]): ActorRef =
        projections.start[ManagedNotes](name, 1, name + "-" + systems) { build =>
          new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore(table), mpjsons, new NoopDocumentStoreCache), shout = false, resetFailure = _ => failure())
        }
      val node = new Node(repairsAtOnce = 1)(projections => {
        a = projection(projections, "m4p-give-a", "m4p_give_a", () => if (failing.get()) Some(new java.sql.SQLException("connection reset", "08006")) else None)
        b = projection(projections, "m4p-give-b", "m4p_give_b", () => None)
        Seq(a, b)
      })
      val note = node.createIn(82, "a", "x")
      Seq(a, b).foreach(switchedTo(_, 1))
      Seq(a, b).foreach(p => awaitAssert(linesOf(p, note) mustBe Some(NoteLines("a", Vector("x"))), 10.seconds))
      val (first, second) = (TestProbe(), TestProbe())
      val wide = RebuildTarget.OneSpace(SpaceId(82))
      first.send(a, RebuildAggregates(wide))
      awaitAssert(builds(a).activeWork must matchPattern { case Some(ActiveWork.RebuildingPart(_, 0, Some(_), _)) => }, 5.seconds)

      second.send(b, RebuildAggregates(wide))
      second.expectMsg(10.seconds, AggregatesRebuilt(wide, 1))
      failing.set(false)
      first.expectMsg(10.seconds, AggregatesRebuilt(wide, 1))
      node.stop()
    }

    Scenario("a projection that does not clear for a targeted rebuild refuses it") {
      var events: ActorRef = null
      val node = new Node()(projections => {
        events = projections.start[ManagedNoteEvents]("m4p-no-target", 1, "m4p-no-target-" + systems) { build =>
          new ManagedNoteEvents(subscriptions, new PostgresDocumentStore[NoteLog](build.documentStore("m4p_no_target"), mpjsons, new NoopDocumentStoreCache))
        }
        Seq(events)
      })
      val note = node.create("note", "x")
      switchedTo(events, 1)

      events.askFor[RebuildRefused](RebuildAggregates(RebuildTarget.OneAggregate(note))).reason must include("clearForRebuild")
      registry.projection("m4p-no-target").flatMap(_.pendingTarget) mustBe None
      node.stop()
    }

    Scenario("O1 a build that waits for its turn, one without a context, and one the registry no longer has each say so") {
      Given("two projections and one build at a time, and one whose aggregates' context the application does not give")
      val slow = new java.util.concurrent.atomic.AtomicReference[Seq[ActorRef]]()
      val node = new Node(settings = BuilderSettings(pageSize = 1, chunkEvents = 1), buildsAtOnce = 1)(projections => {
        val started = Seq("m4p-turn-a", "m4p-turn-b").map(name => notesProjection(projections, name, 1, name.replace('-', '_'), buildDelayMillis = 10))
        slow.set(started)
        started
      })
      (1 to 30).foreach(i => node.create("turn " + i))

      Then("the second one waits for its turn while the first is built")
      awaitAssert(slow.get().map(builds(_).waitsFor) must contain (Some(BuildWait.Turn)), 20.seconds, 5.millis)
      slow.get().foreach(switchedTo(_, 1))
      slow.get().foreach(builds(_).waitsFor mustBe None)
      node.stop()

      var lacking: ActorRef = null
      val without = new Node(contexts = Some(Nil))(projections => { lacking = notesProjection(projections, "m4p-no-context", 1, "m4p_no_context"); Seq(lacking) })
      awaitAssert(builds(lacking).waitsFor mustBe Some(BuildWait.MissingContext(Seq(AggregateType.of[BuildNote].typeName))), 10.seconds)
      without.stop()

      var foreign: ActorRef = null
      val taken = new PostgresProjectionRegistry { override def switch(name: String, build: Int): Boolean = { abandon(name, build); false } }
      val changed = new Node(registryOf = taken)(projections => { foreign = notesProjection(projections, "m4p-taken", 1, "m4p_taken"); Seq(foreign) })
      awaitAssert(builds(foreign).waitsFor mustBe Some(BuildWait.ChangedRegistry), 20.seconds)
      changed.stop()
    }

    Scenario("O4 the plan names what the next start builds, and why; each build that finished is kept with its numbers") {
      Given("a projection of the notes' states and one of their events, built and serving")
      val (states, events) = (ProjectionCode("m4p-planned", 1), ProjectionCode("m4p-planned-events", 1))
      def plan(context: Int, code: ProjectionCode*) = UpdatePlan.read(code, Map(AggregateType.of[BuildNote].typeName -> context))
      plan(1, states, events).map(p => (p.name, p.reason, p.records, p.last)) mustBe
        Seq((states.name, BuildReason.First, None, None), (events.name, BuildReason.First, None, None))
      def start(version: Int, context: AggregateContext[BuildNote]): (Node, Seq[ActorRef]) = {
        var started = Seq.empty[ActorRef]
        val node = new Node(context)(projections => {
          started = Seq(notesProjection(projections, states.name, version, "m4p_planned"),
            projections.start[ManagedNoteEvents](events.name, 1, events.name + "-" + systems) { build =>
              new ManagedNoteEvents(subscriptions, new PostgresDocumentStore[NoteLog](build.documentStore("m4p_planned_events"), mpjsons, new NoopDocumentStoreCache))
            })
          started
        })
        (node, started)
      }
      val (first, built) = start(1, new BuildNoteContext)
      first.create("planned", "one")
      built.foreach(switchedTo(_, 1))
      first.stop()

      Then("the same code builds nothing")
      plan(1, states, events) mustBe empty
      And("a later version of the one is planned with its records, its room and the build before it")
      val later = plan(1, states.copy(version = 2), events).head
      (later.name, later.version, later.reason) mustBe ((states.name, 2, BuildReason.OtherVersion(1)))
      later.records.get must be >= 1L
      later.bytes must be > 0L
      later.last.map(l => (l.build, l.fromVersion, l.version, l.skipped)) mustBe Some((1, None, 1, 0))
      later.last.get.records must be <= later.records.get
      And("a changed context builds what receives its states, and only that")
      plan(2, states, events).map(p => (p.name, p.reason)) mustBe Seq((states.name, BuildReason.ChangedContexts(Seq(AggregateType.of[BuildNote].typeName), certain = true)))

      When("the code of that plan starts")
      val recording = new RecordingMetrics
      ReactiveMetrics(system).use(recording)
      val (second, again) = start(1, new BuildNoteContextV2)
      switchedTo(again.head, 2)
      Then("it builds what the plan said")
      builds(again.last).active.map(_.number) mustBe Some(1)
      registry.history(states.name).map(b => (b.build, b.fromVersion, b.version)) mustBe Seq((2, Some(1), 1), (1, None, 1))
      registry.history(states.name).foreach { b =>
        b.workedMillis must be > 0L
        b.bytes must be > 0L
        b.finished.isBefore(b.started) mustBe false
      }
      And("each phase of the build is measured, and the bus's levels name the projection, not the instance of a build (F335)")
      Seq("Bulk", "GoingLive", "Reconciling").foreach(phase =>
        recording.timed("reactivecqrs.build.phase", Map("projection" -> states.name, "phase" -> phase)).size mustBe 1)
      awaitAssert(recording.gauged("reactivecqrs.bus.behind", Map("subscriber" -> Singletons.nameOf(again.head.path))) mustBe Seq(0L), 10.seconds)
      ReactiveMetrics(system).use(Metrics.NoOp)
      second.stop()
    }

    Scenario("B5, O1 queries are answered while a retired build's table cannot be dropped, which is said and done again") {
      Given("a projection that serves, whose table another session reads in a transaction that stays open")
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-locked", 1, "m4p_locked"); Seq(supervisor) })
      val note = node.create("locked", "one")
      switchedTo(supervisor, 1)
      awaitAssert(linesOf(supervisor, note).isDefined mustBe true, 10.seconds)
      val session = ConnectionPool.borrow()
      session.setAutoCommit(false)
      session.createStatement().executeQuery("SELECT count(*) FROM projection_m4p_locked_v1")

      When("it is built again")
      supervisor.askFor[RebuildStarted](RebuildProjection, 5.seconds) mustBe RebuildStarted(2)
      switchedTo(supervisor, 2)

      Then("the new build answers at once while the old one's table waits for the lock")
      val slowest = (1 to 60).map { _ =>
        val start = System.nanoTime()
        linesOf(supervisor, note) mustBe Some(NoteLines("locked", Vector("one")))
        Thread.sleep(50)
        (System.nanoTime() - start) / 1000000 - 50
      }.max
      slowest must be < 1000L // the lock is waited for 2 s at a time
      And("the table that stays is said, with the reason")
      awaitAssert(builds(supervisor).notDropped match {
        case Seq(NotDropped(Some(1), objects, bytes, StaysBecause.DropFailed(_, kind), _)) =>
          objects must contain ("projection_m4p_locked_v1")
          bytes must be > 0L
          kind mustBe Some("LOCK")
        case other => fail("not dropped: " + other)
      }, 10.seconds)

      When("the other session ends its transaction")
      session.rollback()
      session.close()

      Then("the table goes")
      awaitAssert(tableExists("projection_m4p_locked_v1") mustBe false, 20.seconds)
      awaitAssert(builds(supervisor).notDropped mustBe Nil, 5.seconds)
      subscriptions.hasSubscriptions("projection:m4p-locked_v1") mustBe false
      node.stop()
    }

    Scenario("retiring a projection removed from the code drops its builds and failure records (F94)") {
      var supervisor: ActorRef = null
      val node = new Node()(projections => { supervisor = notesProjection(projections, "m4p-retired", 1, "m4p_retired"); Seq(supervisor) })
      val note = node.create("retired", "a")
      switchedTo(supervisor, 1)
      val subscriber = registry.projection("m4p-retired").get.active.get.subscriber
      subscriptions.recordFailure(subscriber, SubscriptionFailure(SubscriptionType.AGGREGATES, AggregateType.of[BuildNote], note, AggregateVersion(2), "failed",
        java.time.Instant.now))
      node.stop()

      node.projections.runtime.retire("m4p-retired")

      registry.projection("m4p-retired") mustBe None
      tableExists("projection_m4p_retired_v1") mustBe false
      subscriptions.failures(subscriber) mustBe empty
      subscriptions.hasSubscriptions(subscriber) mustBe false
    }
  }
}
