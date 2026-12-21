package io.reactivecqrs.core.rebuild

import java.net.URLEncoder

import io.reactivecqrs.api.{AggregateContext, AggregateType, MessageTooLargeException}
import io.reactivecqrs.api.id.{AggregateId, SpaceId}
import io.reactivecqrs.core.cluster.{Members, Singletons}
import io.reactivecqrs.core.eventbus.EventsBusActor._
import io.reactivecqrs.core.eventstore.{AggregateScope, EventStoreState, PostgresEventStoreState, RestoreFailureSource}
import io.reactivecqrs.core.metrics.ReactiveMetrics
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.ProjectionBuilder._
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._
import io.reactivecqrs.core.util.{BlockingDispatcher, MyActorLogging, SchemaLock}
import org.apache.pekko.actor.{Actor, ActorContext, ActorRef, ActorRefFactory, ActorSystem, OneForOneStrategy, Props, Stash, Status, SupervisorStrategy, Terminated}
import org.slf4j.LoggerFactory

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.reflect.{ClassTag, classTag}
import scala.util.Try
import scala.util.control.NonFatal
import io.reactivecqrs.core.util.Errors

/**
  * @param contexts the aggregate contexts whose states projections receive, for their builds (D59) and for the context
  *                 versions a build records (D63)
  * @param buildsAtOnce how many builds run at the same time; the others wait
  * @param holdBuilds what full builds wait for before they start (CR-2, D89), such as `BuildHold.untilStoreReady`; none
  *                   by default
  */
case class ProjectionsSettings(eventStore: EventStoreState, subscriptionsState: SubscriptionsState, registry: ProjectionRegistry,
                               contexts: Seq[AggregateContext[_]], builder: BuilderSettings = BuilderSettings(),
                               buildsAtOnce: Int = 2, restartAfter: FiniteDuration = 10.seconds, holdBuilds: Option[BuildHold] = None,
                               dropOrphans: Boolean = true)

/**
  * CR-2, D89: full builds of managed projections (their bulk passes, which read the whole store) wait while `heldBy`
  * answers why they must, asked every `checkEvery` while a build waits, on the blocking dispatcher; once it answers None
  * the waiting builds start in the order they asked, and the hold is over for the life of the `Projections`. Builds
  * that wait are subscribed and acknowledge their deliveries unapplied, as while they wait for their turn; the active
  * builds serve on, those under `ServeLive` taking live events (`ServeStale` ones stay as they are, and a projection's
  * first build serves nothing until it is built). Targeted rebuilds (`RebuildAggregates`) and the catch-up after a
  * rollback do not wait: they read only the aggregates they need.
  */
case class BuildHold(heldBy: () => Option[String], checkEvery: FiniteDuration = 30.seconds)

object BuildHold {
  /** Holds full builds until `store` is ready for them (`buildReadiness`: the index of the aggregates' own rows by
    * type and the index of the events by aggregate and version valid), or an operator released them (`releaseBuildHold`). */
  def untilStoreReady(store: PostgresEventStoreState, checkEvery: FiniteDuration = 30.seconds): BuildHold =
    BuildHold(() => store.buildsHeldBy(), checkEvery)
}

/**
  * Runs managed projections (D57, D70): `start` creates a projection's supervisor, whose `ActorRef` the host uses where it
  * used the projection's (queries, `RegisterSubscribers`). The supervisor runs one instance of the projection per build
  * it needs, made by `create` with the build's table names, builds a new version from the store while the active one
  * serves, and switches to it in one update once it caught up. See docs/design/M4-rebuild.md.
  */
class Projections(actors: ActorRefFactory, val settings: ProjectionsSettings) {

  private[rebuild] val sources: Map[AggregateType, ReplaySource] = ReplaySource.of(settings.contexts, settings.eventStore)
  private[rebuild] val contextVersions: Map[String, Int] = settings.contexts.map(c => c.aggregateType.typeName -> c.version).toMap
  private[rebuild] val slots: ActorRef = actors.actorOf(Props(new BuildSlots(settings.buildsAtOnce, settings.holdBuilds)))

  /** Starts the projection `name` at `version`; its supervisor is named `actorName`. The instance `create` makes for a
    * build must take its stores' table names from that build (`build.documentStore(...)`). `P`, the projection's class,
    * names the subscriptions of a projection 0.12 built, which is adopted as it is (D81). In a cluster (started on an
    * actor system with the cluster provider) the supervisor is a singleton (D53): every node starts it, and the
    * `ActorRef` returned is this node's proxy to it, for queries and for this node's event bus (`RegisterSubscribers`).
    * `priority` (D99): among the builds that wait for their turn, or for the hold to end, the one with the highest
    * priority starts first; equal ones in the order they asked. For the projections the others or the users wait for. */
  def start[P <: ProjectionActor : ClassTag](name: String, version: Int, actorName: String, whileBuilding: WhileBuilding = ServeLive,
                                            priority: Int = 0)
                                           (create: ProjectionBuild => P): ActorRef = {
    val spec = ProjectionSpec(name, version, classTag[P].runtimeClass.getName, whileBuilding, priority)
    val props = Props(new ProjectionSupervisor(spec, create, this)).withDispatcher(BlockingDispatcher.id)
    actors match {
      case system: ActorSystem => Singletons.start(system, actorName, props)
      case _ => actors.actorOf(props, actorName)
    }
  }

  /** Drops every build of a projection removed from the code: its tables, its subscription versions and its failures, which
    * would keep permanent deletes waiting (F94). Under the schema lock: every node of a cluster calls it as it starts.
    * While members of an older app-version run (a rolling upgrade, D65), they may still serve the projection and write
    * it: the drop waits until every member runs this node's version or a later one, looked at every 10 s (F132). */
  def retire(name: String): Unit =
    if (Members(system).olderVersionsRun) {
      if (!retiresLater.contains(name)) Projections.log.info("Projection " + name + " is retired once every node runs this version")
      retiresLater += name
      Try(system.scheduler.scheduleOnce(10.seconds)(retire(name))(system.dispatchers.lookup(BlockingDispatcher.id))) // none once the system stops
    } else SchemaLock {
      val builds = settings.registry.builds(name)
      builds.foreach { build =>
        settings.subscriptionsState.clearSubscriptionsInfo(build.subscriber)
        settings.eventStore.clearBuildRestoreFailures(name, build.number) // CR-4
        settings.registry.drop(name, build.number)
      }
      settings.registry.remove(name)
      if (builds.nonEmpty) Projections.log.warn("Projection " + name + " is retired: its builds " + builds.map(_.number).mkString(", ") +
        ", with their tables, subscription versions and failure records, are dropped")
    }

  private val retiresLater = java.util.concurrent.ConcurrentHashMap.newKeySet[String]().asScala

  private def system: ActorSystem = actors match {
    case system: ActorSystem => system
    case context: ActorContext => context.system
    case other => throw new IllegalArgumentException("Projections runs in an actor system or an actor's context, not in " + other)
  }
}

object Projections {
  private val log = LoggerFactory.getLogger(classOf[Projections])
}

/** A managed projection as `Projections.start` describes it to its supervisor: its name and version, the subscriber name
  * of its 0.12 form (adopted as build 0), and what its active build does while a new one is built. */
case class ProjectionSpec(name: String, version: Int, legacySubscriber: String, whileBuilding: WhileBuilding, priority: Int = 0)

/** The messages of a managed projection's supervisor: the `ActorRef` that `Projections.start` returns (chapter 10). */
object ProjectionSupervisor {

  /** What the active build does while a new version of the projection is built on this node (D57, D70). */
  sealed trait WhileBuilding
  /** It keeps applying live events to its tables, with the projection's current code: its queries, parked ones too, see
    * fresh data. For a version whose code can run on the documents of the version before. */
  case object ServeLive extends WhileBuilding
  /** It serves its tables unchanged, taking no deliveries. */
  case object ServeStale extends WhileBuilding

  /** Starts a build of the projection's current version, which replaces the active build once caught up (D63). */
  case object RebuildProjection
  /** The answer to `RebuildProjection`: the build that started. */
  case class RebuildStarted(build: Int)
  /** The answer to a rebuild that cannot run now, for `reason`. */
  case class RebuildRefused(reason: String)

  /** Rebuilds, in place, what the active build derived from the target (D63, R14): the projection clears it
    * (`clearForRebuild`) and forgets its versions of the target's aggregates in one transaction, then gets their events
    * again from the store, a type at a time in the order of its listeners (D96). Answered with `AggregatesRebuilt`, or `RebuildRefused`; one that a stop
    * interrupted runs again at the next start. An organization's aggregates need their space (F49's backfill). */
  case class RebuildAggregates(target: RebuildTarget)
  /** The answer to `RebuildAggregates`: how many aggregates were rebuilt. */
  case class AggregatesRebuilt(target: RebuildTarget, aggregates: Int)

  /** Forwards `message` to the instance of the build in progress, such as `RetryAllFailedSubscriptions` for failures
    * that keep the build from replacing the active one. */
  case class ToBuildInProgress(message: Any)

  /** Asks the supervisor for its `Builds`. */
  case object GetBuilds
  /** `caughtUp`: the build in progress has every event; it replaces the active build once it has no failed subscription.
    * `heldBy`: while full builds are held (CR-2), why; the build in progress then waits to start its bulk pass. */
  case class Builds(name: String, active: Option[BuildRecord], building: Option[BuildRecord], caughtUp: Boolean, heldBy: Option[String] = None)

  /** `priority`: the waiting request with the highest one is granted first (D99). */
  private[rebuild] case class RequestBuildSlot(priority: Int = 0)
  private[rebuild] case object BuildSlotGranted
  private[rebuild] case object ReleaseBuildSlot
  /** To a supervisor whose request waits: why it is held (CR-2), or None once the hold is over. */
  private[rebuild] case class BuildSlotHeld(heldBy: Option[String])

  private case object Start
  private case object CheckSwitch
  private case object RunTargetedBuilder
  private case object CatchUp
  private case object ConfirmSubscriptions
  private val NotConfirmed = "caught up, but the event bus"
  /** C4: the line of a projection's pending targets that says its active build owes a catch-up. */
  private[rebuild] val CatchUpMark = "catch-up"
  private case object RestartBuild

  private[rebuild] def encode(target: RebuildTarget): String = target match {
    case RebuildTarget.OneAggregate(id) => "aggregate:" + id.asLong
    case RebuildTarget.OneType(aggregateType) => "type:" + aggregateType.typeName
    case RebuildTarget.OneSpace(spaceId) => "space:" + spaceId.asLong
  }

  private[rebuild] def decode(text: String): Option[RebuildTarget] = text.split(":", 2) match {
    case Array("aggregate", id) => Some(RebuildTarget.OneAggregate(AggregateId(id.toLong)))
    case Array("type", name) => Some(RebuildTarget.OneType(AggregateType(name)))
    case Array("space", id) => Some(RebuildTarget.OneSpace(SpaceId(id.toLong)))
    case _ => None
  }
}

/** F311: the first part of a catch-up. The active build forgets the aggregates it has versions of that the store no
  * longer has: they were deleted for good while it served unchanged, and only the abandoned build saw that. Each is
  * cleared as a targeted rebuild clears one aggregate (`clearForRebuild`), with nothing to build after. */
private[rebuild] class DeletedSweep(instance: ActorRef, subscriber: String, eventStore: EventStoreState, subscriptions: SubscriptionsState,
                                    supervisor: ActorRef) extends Actor {
  import DeletedSweep._
  private var after = AggregateId(Long.MinValue)
  private var waiting = Vector[AggregateId]()
  private var removed = 0

  override def preStart(): Unit = self ! Next

  override def receive: Receive = {
    case Next => waiting.headOption match {
      case Some(id) => instance ! ResetForRebuild(RebuildTarget.OneAggregate(id), () => Seq(id))
      case None =>
        val page = subscriptions.subscribedAggregates(subscriber, after, PageSize)
        if (page.isEmpty) finish(Swept(removed, None)) else {
          after = page.last
          waiting = eventStore.missingAggregates(page).toVector
          self ! Next
        }
    }
    case ResetForRebuildDone(_) =>
      waiting = waiting.drop(1)
      removed += 1
      self ! Next
    case Status.Failure(e: UnsupportedOperationException) => finish(Swept(removed, Some(Errors.message(e))))
    case Status.Failure(e) => throw e // the supervisor runs the catch-up again
  }

  private def finish(result: Swept): Unit = {
    supervisor ! result
    context.stop(self)
  }
}

private[rebuild] object DeletedSweep {
  val PageSize = 1000
  private case object Next
  /** `refused`: why the projection cleared none (it does not implement `clearForRebuild`). */
  case class Swept(removed: Int, refused: Option[String])
}

/** F202: a catch-up builder starts at the reconciliation: what the build lacks, aggregate by aggregate. */
private[rebuild] object ReconcileOnly extends BuildPositions {
  override def read(): BuildPosition = BuildPosition(bulkDone = true, 0L)
  override def save(position: BuildPosition): Unit = ()
}

/** A targeted rebuild's builder reads nothing back after a stop: the rebuild runs again whole. */
private[rebuild] object NoPositions extends BuildPositions {
  override def read(): BuildPosition = BuildPosition.Start
  override def save(position: BuildPosition): Unit = ()
}

/** At most `slots` builds at once, granted by priority (D99) and, among equal ones, in the order they were asked for; a
  * supervisor holds or waits for one at most. With a `hold` (CR-2), none is granted until it is over. */
private[rebuild] class BuildSlots(slots: Int, hold: Option[BuildHold] = None) extends Actor with MyActorLogging {
  private var holders = Set[ActorRef]()
  private val waiting = mutable.ArrayBuffer[ActorRef]() // in the order they asked
  private var priorities = Map[ActorRef, Int]()
  private var heldBy: Option[String] = None // the hold's last answer, while it holds
  private var released = hold.isEmpty
  private var checking = false
  private var checkDue = false // a check is scheduled

  private case class Checked(answer: Try[Option[String]])
  private case object Check

  override def receive: Receive = {
    case RequestBuildSlot(priority) =>
      val supervisor = sender()
      if (!holders.contains(supervisor) && !waiting.contains(supervisor)) {
        context.watch(supervisor)
        waiting += supervisor
        priorities += supervisor -> priority
        grantWaiting()
        if (heldBy.isDefined) supervisor ! BuildSlotHeld(heldBy)
      }
    case ReleaseBuildSlot =>
      leave(sender())
      release(sender())
    case Terminated(supervisor) =>
      leave(supervisor)
      release(supervisor)
    case Check =>
      checkDue = false
      check()
    case Checked(answer) =>
      checking = false
      checked(answer.fold(e => Some("the hold could not be checked: " + Errors.describe(e)), identity))
  }

  private def grantWaiting(): Unit =
    if (!released) check()
    else while (holders.size < slots && waiting.nonEmpty) {
      val next = waiting.maxBy(priorities) // the first of the highest priority: maxBy keeps the first of equal ones
      leave(next)
      grant(next)
    }

  private def leave(supervisor: ActorRef): Unit = {
    waiting -= supervisor
    priorities -= supervisor
  }

  // The hold is asked off this actor's thread, as it may read the database; only while a build waits.
  private def check(): Unit = for (h <- hold if !released && !checking && !checkDue && waiting.nonEmpty) {
    checking = true
    val blocking = context.system.dispatchers.lookup(BlockingDispatcher.id)
    scala.concurrent.Future(h.heldBy())(blocking).onComplete(answer => self ! Checked(answer))(blocking)
  }

  private def checked(answer: Option[String]): Unit = answer match {
    case None =>
      if (heldBy.isDefined) {
        log.info("Full builds of projections are released; the " + waiting.size + " waiting start in turn (CR-2)")
        waiting.foreach(_ ! BuildSlotHeld(None))
      }
      heldBy = None
      released = true
      gauge(0L)
      grantWaiting()
    case Some(reason) =>
      if (!heldBy.contains(reason)) {
        if (heldBy.isEmpty) log.warning("Full builds of projections are held: " + reason + "; " + waiting.size + " wait (CR-2)")
        heldBy = Some(reason)
        waiting.foreach(_ ! BuildSlotHeld(heldBy))
      }
      gauge(waiting.size.toLong)
      for (h <- hold if waiting.nonEmpty) {
        checkDue = true
        context.system.scheduler.scheduleOnce(h.checkEvery, self, Check)(context.dispatcher)
      }
  }

  private def gauge(held: Long): Unit = ReactiveMetrics(context.system).metrics.gauge("reactivecqrs.builds.held", Map.empty, held)

  private def grant(supervisor: ActorRef): Unit = {
    holders += supervisor
    supervisor ! BuildSlotGranted
  }

  private def release(supervisor: ActorRef): Unit = {
    if (holders.contains(supervisor)) {
      holders -= supervisor
      grantWaiting()
    }
    if (heldBy.isDefined) gauge(waiting.size.toLong)
  }
}

/** The position of a build in the registry (D61). */
private[rebuild] class RegistryBuildPositions(registry: ProjectionRegistry, name: String, build: Int) extends BuildPositions {
  override def read(): BuildPosition = registry.projection(name).flatMap(p => (p.building ++ p.active).find(_.number == build))
    .map(_.position).getOrElse(BuildPosition.Start)
  override def save(position: BuildPosition): Unit = registry.savePosition(name, build, position)
}

/**
  * The supervisor of one managed projection (D57, D70): it reads the registry, runs an instance of the projection for
  * the active build and one for the build in progress (each with its own tables and subscriptions), forwards every
  * other message to the instance that serves, builds through a `ProjectionBuilder` and switches. JDBC runs on its thread:
  * it is created on the blocking dispatcher.
  */
class ProjectionSupervisor(spec: ProjectionSpec, create: ProjectionBuild => ProjectionActor, runtime: Projections)
  extends Actor with Stash with MyActorLogging {

  private val settings = runtime.settings
  private val registry = settings.registry

  private case class Instance(record: BuildRecord, ref: ActorRef, subscribed: Boolean)
  // F192: a targeted rebuild to do: of the active build (`build` None), or of the build in progress (its number) once it
  // caught up, before it switches in, as its bulk pass may have read the aggregates before they changed. Kept in the
  // registry until done, so a stop loses none; `requesters` are answered when it is done.
  private case class Job(target: RebuildTarget, build: Option[Int], requesters: Vector[ActorRef])
  private case class Targeted(job: Job, types: Seq[AggregateType], aggregates: Int, builder: Option[ActorRef]) {
    def target: RebuildTarget = job.target
  }

  private var active: Option[Instance] = None
  private var building: Option[Instance] = None // the same instance as `active` while a new projection is built first
  private var listeners: Seq[(AggregateType, SubscriptionType)] = Nil
  // M5: the bus of every node asks (through this supervisor's singleton proxy, which it names), and each is sent the
  // later changes. `unanswered`: buses that asked before the instances were known, or asked again.
  private var buses = Map[ActorRef, ActorRef]()
  private var unanswered = Map[ActorRef, ActorRef]()
  // A retired build's instance stops only once every bus that delivered to it removed it.
  private val removing = mutable.Map[ActorRef, Set[ActorRef]]()
  private var builder: Option[ActorRef] = None
  private var caughtUp = false
  private val retiring = mutable.Map[ActorRef, BuildRecord]()
  private var targeted: Option[Targeted] = None // the job running
  // F202: a build was abandoned, while which the active build may have served unchanged (ServeStale): it catches up.
  private var catchUpDue = false
  private var catchingUp: Option[ActorRef] = None
  private var jobs = Vector[Job]() // the jobs waiting, in order
  private var buildStopped = false // the build's instance stopped by itself; a new one starts after a wait
  private var heldBy: Option[String] = None // CR-2: why the build waits for its slot, while full builds are held
  private var reports = Map[ActorRef, BuildStatus]() // CR-7: what each running builder reported last
  // F110: instances that stopped, kept in the bus as stopped subscribers (their events stay in the outbox) until their
  // replacements are subscribed; then they leave it, and their outbox rows go to the replacements.
  private var replaced = Vector[ActorRef]()
  // C3: per instance, the buses that have not confirmed its subscriptions (`SubscriptionsAdded`). A message between nodes
  // may be lost; a bus without the subscriptions would acknowledge events the instance never gets. Until every bus
  // confirmed, the add is sent again, and what relies on the instance being delivered to waits (`covered`): its build
  // from the store, the removal of the instances it replaces, the switch.
  private var unconfirmed = Map[ActorRef, Set[ActorRef]]()
  private var whenCovered = Vector[() => Unit]()
  private var confirmDue = false
  private var children = 0 // names each child once, so a new one never meets the name of one still stopping
  // D98: why the build does not move while no builder runs (its builder or its instance stopped and starts again), since
  // when; and what the child that stopped last failed with, if it failed.
  private var trouble = Option.empty[(String, java.time.Instant)]
  // F356: why the build in progress does not move or switch though nothing is retried: what only an operator ends (failed
  // subscriptions, a wiring fault, a registry that names another build) or what it waits for. Said in its status.
  private var blocked = Option.empty[String]
  private var failedLogged = -1 // the number of failed subscriptions last logged, so the line is not repeated every 30 s
  private var childFailure = Option.empty[(ActorRef, String)]

  // AR7: an instance that fails to start (its stores cannot be made) is stopped, not restarted, and the projection
  // starts again after a wait.
  override val supervisorStrategy: SupervisorStrategy = OneForOneStrategy() { case e =>
    childFailure = Some((sender(), Errors.describe(e)))
    SupervisorStrategy.Stop
  }

  // The build waits to start again after `what` stopped: said in its status, with the failure `stopped` ended with.
  private def troubled(what: String, stopped: ActorRef): Unit =
    trouble = Some((what + " stopped" + causeOf(stopped) + "; it starts again in " + settings.restartAfter, trouble.fold(java.time.Instant.now)(_._2)))

  // What the child that stopped failed with, for the log line and the status: the strategy's own line is Pekko's.
  private def causeOf(stopped: ActorRef): String = childFailure.collect { case (`stopped`, failure) => ": " + failure }.getOrElse("")

  override def preStart(): Unit = self ! Start

  override def receive: Receive = guarded(starting)

  // AR7: a message the supervisor fails on (the registry or the store unavailable) is logged and answered with the
  // failure. A restart would stop the instances, and the new ones would never be subscribed: the bus asks once.
  private def guarded(handler: Receive): Receive = {
    case message if handler.isDefinedAt(message) =>
      try handler(message) catch {
        case NonFatal(e) =>
          log.error(e, "Projection " + spec.name + " failed on " + message.getClass.getSimpleName)
          sender() ! Status.Failure(e)
      }
  }

  private def serving: Option[Instance] = active.orElse(building)

  private def runningBuild: Option[Instance] = building.filterNot(_ => buildStopped)

  // F258: the projection's name first, so the bus's status, gauges and logs, which name a subscriber by its actor's name,
  // tell the projections apart; a name an actor path cannot hold is encoded.
  private def childName(prefix: String, build: Int): String = {
    children += 1
    URLEncoder.encode(spec.name, "UTF-8") + "-" + prefix + "-" + build + "-" + children
  }

  // ************** Start

  private def starting: Receive = {
    case Start => try decideBuilds() catch {
      case NonFatal(e) => retryStart("its builds could not be read", e)
    }
    case Listeners(subscriptions) if serving.exists(_.ref == sender()) =>
      listeners = subscriptions
      trouble = None
      try rebuildForChangedContexts() catch {
        case NonFatal(e) if active.isDefined =>
          log.error(e, "Projection " + spec.name + " could not rebuild for changed contexts. The active build serves until the next start")
        case NonFatal(e) => retryStart("its first build could not be replaced after a context change", e)
      }
      if (serving.isDefined) startServing()
    case GetSubscriptionRequests(registered) => asked(sender(), registered) // answered once the instances are known
    case Terminated(ref) => terminated(ref)
    // F356: GetBuilds waits until the registry is known, but startup status is available immediately.
    case GetBuildStatus => sender() ! BuildStatus("Starting", 0, 0, 0, 0, 0, retrying = trouble.map(_._1), retryingSince = trouble.map(_._2))
    case _ => stash()
  }

  private def startServing(): Unit = {
    connect()
    dropOrphans()
    context.become(guarded(running))
    unstashAll()
    // The targeted rebuilds a stop interrupted run again; those of a build that is no longer in progress are not needed:
    // a later build reads the store as it is now.
    logged("could not read its pending targeted rebuilds; they run at the next start") {
      jobs = registry.projection(spec.name).flatMap(_.pendingTarget).toVector.flatMap(_.split("\n")).flatMap(decodeJob)
        .filter(_.build.forall(n => building.exists(_.record.number == n)))
      saveJobs()
      runNextJob()
    }
    catchUp()
  }

  private def retryStart(reason: String, e: Throwable): Unit = {
    log.error(e, "Projection " + spec.name + ": " + reason + "; trying again in " + settings.restartAfter)
    trouble = Some((reason + " (" + Errors.describe(e) + "); it tries again in " + settings.restartAfter,
      trouble.fold(java.time.Instant.now)(_._2)))
    (active ++ building).foreach(i => context.stop(i.ref))
    active = None
    building = None
    unconfirmed = Map.empty
    whenCovered = Vector.empty
    context.become(guarded(starting))
    context.system.scheduler.scheduleOnce(settings.restartAfter, self, Start)(context.dispatcher)
  }

  private def asked(bus: ActorRef, registered: ActorRef): Unit = {
    context.watch(bus)
    unanswered += bus -> registered
  }

  private def decideBuilds(): Unit = {
    var registered = registry.projection(spec.name).getOrElse(adoptOrBuild())
    // A build of a version the code no longer has is superseded.
    registered.building.filter(_.version != spec.version).foreach { stale =>
      log.info("Projection " + spec.name + " abandons build " + stale.number + " of version " + stale.version + ": the code is at version " + spec.version)
      // C4: the catch-up is owed from before the abandon is committed, so a stop at any point after leaves it recorded.
      if (registered.active.isDefined) registry.setPendingTarget(spec.name,
        Some((CatchUpMark +: registered.pendingTarget.toVector.flatMap(_.split("\n")).filterNot(_ == CatchUpMark)).mkString("\n")))
      registry.abandon(spec.name, stale.number)
      drop(stale)
      registered = registry.projection(spec.name).get
    }
    // F282: whether the active build served unchanged was the abandoned version's choice, which this code does not
    // know, so it catches up after any abandoned build; where it missed nothing, the reconciliation applies nothing.
    // The mark stays in the registry until the catch-up ended or another build replaced the active one.
    catchUpDue = registered.active.isDefined && registered.pendingTarget.exists(_.split("\n").contains(CatchUpMark))
    if (registered.building.isEmpty && registered.active.forall(_.version != spec.version)) {
      startBuild()
      registered = registry.projection(spec.name).get
    }
    // F116: a build retired or abandoned before a stop let it be dropped is dropped now.
    val kept = (registered.active ++ registered.building).map(_.number).toSet
    registry.builds(spec.name).filterNot(b => kept.contains(b.number)).foreach(drop)
    active = registered.active.map(instanceOf)
    building = registered.building.map(b => active.filter(_.record.number == b.number).getOrElse(instanceOf(b)))
    log.info("Projection " + spec.name + " " + describe)
    serving.foreach(_.ref ! GetListeners)
  }

  // D81: a projection 0.12 built is adopted, with its tables and the subscription rows of its class, at the version 0.12
  // recorded, or at the code's version when it recorded none. F355: only where those rows are stored. A version alone
  // proves nothing about the tables: the class may have been renamed since (the rows are another name's, and every event
  // would be applied again to 0.12's documents), or the registry lost a projection whose 0.12 tables are gone. Such a
  // projection, as one with no trace, is built from the store.
  private def adoptOrBuild(): RegisteredProjection = {
    val legacy = registry.legacyVersions()
    val recorded = legacy.projections.get(spec.name)
    if (settings.subscriptionsState.hasSubscriptions(spec.legacySubscriber)) {
      val version = recorded.getOrElse(spec.version)
      registry.adopt(spec.name, version, spec.legacySubscriber, runtime.contextVersions ++ recorded.fold(Map.empty[String, Int])(_ => legacy.aggregates))
      log.info("Projection " + spec.name + ": the read model 0.12 built is adopted as build 0, at version " + version)
    } else {
      recorded.foreach { version =>
        log.warning("Projection " + spec.name + ": 0.12 recorded its version " + version + ", but no subscriptions of " + spec.legacySubscriber +
          " are stored (it took no event, its class was renamed or moved since, or its read model was removed), so it is not adopted: it is " +
          "built from the store, and answers from what is built so far until then")
      }
      startBuild()
    }
    registry.projection(spec.name).get
  }

  // F354: a build never starts on what a build the registry forgot left under its name. The versions stored under the
  // subscriber it will have are cleared before it is recorded (they would make it skip every aggregate they name, and
  // switch in without them), and its tables are dropped when it first names them (`recordObject`).
  private def startBuild(): BuildRecord = {
    val (number, suffix) = registry.nextBuild(spec.name, spec.version)
    val subscriber = ProjectionRegistry.subscriber(spec.name, suffix)
    if (settings.subscriptionsState.hasSubscriptions(subscriber))
      log.warning("Projection " + spec.name + ": subscription versions of a build the registry does not have were stored under " + subscriber +
        "; they are cleared, so build " + number + " applies every event (F354)")
    settings.subscriptionsState.clearSubscriptionsInfo(subscriber)
    settings.eventStore.clearBuildRestoreFailures(spec.name, number)
    registry.startBuild(spec.name, spec.version, runtime.contextVersions)
  }

  private def instanceOf(record: BuildRecord): Instance = {
    val build = new ProjectionBuild(record, registry, current = record.version == spec.version)
    val ref = context.watch(context.actorOf(Props(create(build)).withDispatcher(BlockingDispatcher.id), childName("build", record.number)))
    ref ! BindSubscriber(record.subscriber)
    Instance(record, ref, subscribed = false)
  }

  // D63: a build records the context versions it was built with; the projection is built again when a context whose
  // states it receives changed.
  private def rebuildForChangedContexts(): Unit = building.orElse(active).foreach { candidate =>
    val stateTypes = listeners.collect { case (t, kind) if kind != SubscriptionType.EVENTS => t.typeName }.toSet
    val changed = stateTypes.filter(t => runtime.contextVersions.get(t).exists(v => candidate.record.contexts.get(t).exists(_ != v)))
    if (changed.nonEmpty) {
      log.info("Projection " + spec.name + " is built again: the version of " + changed.mkString(", ") + " changed (D63)")
      // Reconciliation compares event versions only. It cannot repair the prefix of a resumed build
      // made with different handlers. Keep the old objects reserved until their instance has stopped.
      building.foreach { stale =>
        // Never subscribe this instance if the registry is unavailable. A separate active build can still serve.
        context.stop(stale.ref)
        active = active.filterNot(_.ref == stale.ref)
        building = None
        registry.abandon(spec.name, stale.record.number)
        retiring += stale.ref -> stale.record
      }
      building = Some(instanceOf(startBuild()))
      if (active.isEmpty) active = building
    }
  }

  // The instances that take deliveries are subscribed: the build in progress, and the active build unless it serves
  // unchanged meanwhile. The build in progress acknowledges deliveries unapplied from the start: its builder reads them.
  private def connect(): Unit = {
    runningBuild.foreach(_.ref ! BuildFromStore(self))
    subscribeTakers()
    // C3: the builder reads the store only once every bus delivers to the build, so its reconciliation misses nothing.
    runningBuild.foreach(_ => covered(() => if (runningBuild.isDefined) runtime.slots ! RequestBuildSlot(spec.priority)))
  }

  private def covered(action: () => Unit): Unit = if (unconfirmed.isEmpty) action() else whenCovered :+= action

  private def runCovered(): Unit = if (unconfirmed.isEmpty) {
    val waiting = whenCovered
    whenCovered = Vector.empty
    waiting.foreach(_())
    if (blocked.exists(_.startsWith(NotConfirmed))) blocked = None
    trySwitch()
  }

  private def confirmedBy(bus: ActorRef, subscribers: Seq[ActorRef]): Unit = {
    unconfirmed = unconfirmed.map { case (instance, waiting) => instance -> (if (subscribers.contains(instance)) waiting - bus else waiting) }
      .filter(_._2.nonEmpty)
    runCovered()
  }

  private def confirmLater(): Unit = if (!confirmDue && unconfirmed.nonEmpty) {
    confirmDue = true
    context.system.scheduler.scheduleOnce(settings.restartAfter, self, ConfirmSubscriptions)(context.dispatcher)
  }

  // Sent again to the buses that did not answer; an instance that is gone, or a bus that ended, is waited for no more.
  private def confirmAgain(): Unit = {
    confirmDue = false
    val instances = (active ++ building).map(i => i.ref -> i).toMap
    unconfirmed = unconfirmed.collect { case (ref, waiting) if instances.contains(ref) => ref -> waiting.intersect(buses.keySet) }.filter(_._2.nonEmpty)
    unconfirmed.foreach { case (ref, waiting) =>
      log.warning("Projection " + spec.name + ": " + waiting.map(_.path.address).mkString(", ") + " did not confirm the subscriptions of build " +
        instances(ref).record.number + "; they are sent again")
      waiting.foreach(bus => bus ! AddSubscriptions(requestsOf(instances(ref)), Some(buses(bus))))
    }
    runCovered()
    confirmLater()
  }

  // Buses answered before get the new takers' subscriptions; buses that asked get every subscription. Until a bus has
  // asked, nothing is subscribed: it is answered when it does.
  private def subscribeTakers(): Unit = (buses.keys ++ unanswered.keys).headOption.foreach { anyBus =>
    def takesDeliveries(i: Instance) = building.isEmpty || building.exists(_.ref == i.ref) || spec.whileBuilding == ServeLive
    val takers = (active ++ runningBuild).toSeq.distinct.filter(i => !i.subscribed && takesDeliveries(i))
    takers.foreach(_.ref ! ConnectedTo(anyBus)) // where it asks for re-publications until a delivery names its bus
    markSubscribed(takers)
    val added = takers.flatMap(requestsOf)
    if (added.nonEmpty && buses.nonEmpty) {
      buses.foreach { case (bus, registered) => bus ! AddSubscriptions(added, Some(registered)) }
      takers.foreach(taker => unconfirmed += taker.ref -> buses.keySet)
      confirmLater()
    }
    val all = (active ++ building).toSeq.distinct.filter(_.subscribed).flatMap(requestsOf)
    unanswered.foreach { case (bus, registered) => bus ! SubscriptionRequests(all, registered) }
    buses ++= unanswered
    unanswered = Map.empty
    // C3: the stopped instances keep their outbox rows in a bus until it confirmed their replacements.
    val leaving = replaced
    replaced = Vector.empty
    if (leaving.nonEmpty) covered(() => for (bus <- buses.keys; old <- leaving) bus ! RemoveSubscriber(old, keepOutbox = true))
  }

  private def markSubscribed(instances: Seq[Instance]): Unit = {
    def marked(i: Instance) = if (instances.exists(_.ref == i.ref)) i.copy(subscribed = true) else i
    active = active.map(marked)
    building = building.map(marked)
  }

  private def requestsOf(instance: Instance): Seq[SubscribeRequest] = listeners.map {
    case (aggregateType, SubscriptionType.EVENTS) => SubscribeForEvents(aggregateType, instance.ref)
    case (aggregateType, SubscriptionType.AGGREGATES) => SubscribeForAggregates(aggregateType, instance.ref)
    case (aggregateType, _) => SubscribeForAggregatesWithEvents(aggregateType, instance.ref)
  }

  // ************** Running

  private def running: Receive = {
    case tooLarge @ Status.Failure(_: MessageTooLargeException) => sender() ! tooLarge // F263: a query too large to cross nodes
    case GetSubscriptionRequests(registered) =>
      asked(sender(), registered)
      subscribeTakers()
    case SubscriptionsAdded(subscribers) => confirmedBy(sender(), subscribers)
    case ConfirmSubscriptions => confirmAgain()
    case BuildSlotHeld(reason) => heldBy = reason
    case BuildSlotGranted =>
      heldBy = None
      if (runningBuild.isDefined && builder.isEmpty) startBuilder()
      else if (builder.isEmpty) runtime.slots ! ReleaseBuildSlot // nothing to build any more
    case RestartBuild => if (buildStopped) building.foreach { stopped =>
      buildStopped = false
      building = Some(instanceOf(stopped.record))
      connect()
    }
    case DeletedSweep.Swept(removed, refused) if catchingUp.contains(sender()) =>
      if (removed > 0) log.warning("Projection " + spec.name + ": the active build forgot " + removed + " aggregates that the store no longer has (F311)")
      refused.foreach(why => log.warning("Projection " + spec.name + " has versions of aggregates that the store no longer has and cannot clear what " +
        "it derived from them (" + why + "). Those deleted for good while it served unchanged keep their documents until it is built again"))
      catchingUp = None
      reconcile()
      if (catchingUp.isEmpty) catchUpDue = true // a build began meanwhile: still owed unless that build switches in
    case BuildCaughtUp if catchingUp.contains(sender()) =>
      log.info("Projection " + spec.name + ": the active build caught up with what it missed while the abandoned build was built")
      catchingUp = None
      saveJobs() // without the catch-up's mark
    case CatchUp => catchUp()
    case BuildCaughtUp if targeted.exists(_.builder.contains(sender())) => targetRebuilt()
    case BuildCaughtUp =>
      caughtUp = true
      runtime.slots ! ReleaseBuildSlot
      runNextJob() // the build's own targeted rebuilds, before it switches in
      trySwitch()
    case RebuildAggregates(target) => rebuildTarget(target, sender())
    // R17: a purge waits for builds; its other messages go to the active build.
    case check: PurgeCheck => (building, targeted.map(_.job).orElse(jobs.headOption), active) match {
      case (Some(b), _, _) => sender() ! PurgeCheckAnswer(spec.name, Some("build " + b.record.number + " of projection " + spec.name + " is in progress"))
      // F313: a catch-up reads aggregates that the purge deletes; what it read before could be written after.
      case _ if catchUpDue || catchingUp.isDefined =>
        sender() ! PurgeCheckAnswer(spec.name, Some("projection " + spec.name + " is catching up after an abandoned build"))
      case (_, Some(j), _) => sender() ! PurgeCheckAnswer(spec.name, Some("the rebuild of " + j.target + " by projection " + spec.name + " is in progress"))
      case (_, _, Some(a)) => a.ref.forward(check)
      case _ => sender() ! PurgeCheckAnswer(spec.name, Some("projection " + spec.name + " has no active build"))
    }
    case message @ (_: PurgedAggregates | _: PurgeSpace) => active match {
      case Some(a) => a.ref.forward(message)
      case None => sender() ! Status.Failure(new IllegalStateException("Projection " + spec.name + " has no active build"))
    }
    case ResetForRebuildDone(aggregates) if targeted.isDefined =>
      targeted = targeted.map(_.copy(aggregates = aggregates))
      startTargetedBuilder()
    case RunTargetedBuilder => startTargetedBuilder()
    case Status.Failure(e) if targeted.exists(t => t.builder.isEmpty && instanceOfJob(t.job).exists(_.ref == sender())) =>
      val t = targeted.get
      if (e.isInstanceOf[UnsupportedOperationException]) log.info("Projection " + spec.name + " does not rebuild " + t.target + ": " + Errors.message(e))
      else log.error("Projection " + spec.name + " cannot rebuild " + t.target + ": " + Errors.describe(e))
      targeted = None
      saveJobs() // before the answer: the registry says what is left once the requester hears
      t.job.requesters.foreach(_ ! RebuildRefused(Errors.message(e)))
      runNextJob()
      trySwitch()
    case CheckSwitch => trySwitch()
    case status: ProjectionStatus if building.exists(_.ref == sender()) =>
      if (buildJobsWaiting) blocked = Some("caught up; its targeted rebuilds run before it replaces the active build") // the last of them tries again
      else if (status.failures.isEmpty && status.retrying.isEmpty) switchNow() else {
        // `failures` holds the first 100 only, and an aggregate retried now may be among them: the total counts each once.
        val failed = math.max(status.failuresTotal, status.failures.size) + status.retrying.count(id => !status.failures.exists(_.aggregateId == id))
        blocked = Some("caught up; " + failed + " failed subscriptions keep it from replacing the active build: retry or skip them " +
          "(ToBuildInProgress with RetryAllFailedSubscriptions, RetryFailedSubscription, SkipFailedVersion or SkipAggregate)")
        if (failed != failedLogged) {
          failedLogged = failed
          log.warning("Projection " + spec.name + ": build " + building.get.record.number + " caught up with " + failed +
            " failed subscriptions; it replaces the active build once they are retried or skipped (ToBuildInProgress)")
        }
        context.system.scheduler.scheduleOnce(30.seconds, self, CheckSwitch)(context.dispatcher)
      }
    case SubscriberRemoved(old) => removedFrom(old, sender())
    case RebuildProjection => rebuild()
    case SkipAggregate(aggregateId) => serving match {
      case Some(s) => skipAggregate(s, aggregateId)
      case None => sender() ! RebuildRefused("no build serves")
    }
    case ToBuildInProgress(SkipAggregate(aggregateId)) => runningBuild match {
      case Some(b) => skipAggregate(b, aggregateId)
      case None => sender() ! RebuildRefused("no build is running")
    }
    case BuildFailureCleared(aggregateId) => (active ++ building).find(_.ref == sender()).foreach { i =>
      logged("could not clear the record of aggregate " + aggregateId.asLong + "'s failed restore")(
        settings.eventStore.clearRestoreFailure(aggregateId, failuresOf(i.record)))
    }
    case BuildAggregateSkipped(aggregateId, aggregateType) => (active ++ building).find(_.ref == sender()).foreach { i =>
      logged("could not mark the record of aggregate " + aggregateId.asLong + " skipped")(aggregateType match {
        case Some(t) => settings.eventStore.restoreFailureSkipped(aggregateId, t, failuresOf(i.record))
        case None => settings.eventStore.clearRestoreFailure(aggregateId, failuresOf(i.record)) // it is gone
      })
    }
    case ToBuildInProgress(message) => runningBuild match {
      case Some(b) => b.ref.forward(message)
      case None => sender() ! RebuildRefused("no build is running")
    }
    case GetBuilds => sender() ! Builds(spec.name, active.map(_.record), building.map(b => saved(b.record)), caughtUp, heldBy.filter(_ => building.isDefined))
    // F152: the running builder answers, a full build's or a targeted rebuild's.
    case BuildStatusReport(status) => reports += sender() -> status
    // CR-7: answered at once, from what the builder reported last, never waiting on its reads.
    case GetBuildStatus => builder.orElse(targeted.flatMap(_.builder)) match {
      case Some(b) => sender() ! reports.getOrElse(b, BuildStatus("Starting", saved(building.getOrElse(active.get).record).position.position, 0, 0, 0, 0))
      case None => sender() ! building.fold(BuildStatus.NoBuild)(b =>
        BuildStatus.waiting(saved(b.record).position.position, heldBy).copy(retrying = trouble.map(_._1).orElse(blocked), retryingSince = trouble.map(_._2)))
    }
    case request: RequestRepublish => builder.foreach(_.forward(request)) // from the build in progress, before its builder runs
    case Terminated(ref) => terminated(ref)
    case message => serving.foreach(_.ref.forward(message))
  }

  // F152: an instance's record keeps the position its build started from; the builder saves its progress in the registry.
  // Without the registry the answer has the position the build started from.
  private def saved(record: BuildRecord): BuildRecord =
    Try(registry.builds(spec.name)).toOption.flatMap(_.find(_.number == record.number)).getOrElse(record)

  // CR-4: where a build's builder records the aggregates it cannot restore.
  private def failuresOf(record: BuildRecord): RestoreFailureSource.Build = RestoreFailureSource.Build(spec.name, record.number, record.subscriber)

  // CR-4: the instance skips every version of the aggregate up to the one stored (none of an aggregate that is gone);
  // once it did, it tells this supervisor, which marks the build's record (`BuildAggregateSkipped`).
  private def skipAggregate(instance: Instance, aggregateId: AggregateId): Unit = {
    val aggregateType = settings.eventStore.generationAndType(aggregateId)._2.map(AggregateType(_))
    if (aggregateType.exists(t => !listeners.exists(_._1 == t))) {
      sender() ! RebuildRefused("aggregate " + aggregateId.asLong + " is a " + aggregateType.get.simpleName + ", which projection " + spec.name + " does not receive")
    } else instance.ref.forward(SkipAggregateUpTo(aggregateId, aggregateType,
      settings.eventStore.storedVersion(aggregateId).fold(io.reactivecqrs.api.AggregateVersion.ZERO)(_._1)))
  }

  private def startBuilder(): Unit = runningBuild.foreach { b =>
    val missing = listeners.collect { case (t, kind) if kind != SubscriptionType.EVENTS && !runtime.sources.contains(t) => t.typeName }.distinct
    if (missing.nonEmpty) {
      log.error("Projection " + spec.name + " cannot be built: no aggregate context of " + missing.mkString(", ") + " was given to Projections")
      blocked = Some("cannot be built: no aggregate context of " + missing.mkString(", ") + " was given to Projections; it is built once the " +
        "application passes them (ProjectionsSettings.contexts) and starts again")
      runtime.slots ! ReleaseBuildSlot
    } else {
      val positions = new RegistryBuildPositions(registry, spec.name, b.record.number)
      trouble = None // a builder runs again: it says itself whether it moves
      blocked = None
      failedLogged = -1
      builder = Some(context.watch(context.actorOf(Props(new ProjectionBuilder(b.ref, b.record.subscriber, BuildPlan(listeners), settings.eventStore,
        settings.subscriptionsState, runtime.sources, positions, self, settings.builder, restoreFailures = Some(failuresOf(b.record)), reportStatus = true))
        .withDispatcher(BlockingDispatcher.id),
        childName("builder", b.record.number))))
    }
  }

  // A build with failed subscriptions does not replace the active one until they are repaired, nor one with targeted
  // rebuilds still to do (F192).
  private def trySwitch(): Unit = if (caughtUp && !buildJobsWaiting) {
    if (unconfirmed.isEmpty) building.foreach(_.ref ! GetProjectionStatus)
    else blocked = Some(NotConfirmed + " of " + unconfirmed.values.flatten.map(_.path.address).toSeq.distinct.mkString(", ") +
      " has not confirmed its subscriptions, so it does not switch; they are sent again every " + settings.restartAfter)
  }

  private def buildJobsWaiting: Boolean = (targeted.map(_.job) ++ jobs).exists(_.build.isDefined)

  // F235: a switch that committed although its caller saw a failure is found done when it is tried again.
  private def switchNow(): Unit = building.foreach { b =>
    val switched = try Some(registry.switch(spec.name, b.record.number) ||
      registry.projection(spec.name).flatMap(_.active).exists(_.number == b.record.number)) catch {
      case NonFatal(e) =>
        log.error(e, "Projection " + spec.name + " could not switch to build " + b.record.number + "; it tries again in " + settings.restartAfter)
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, CheckSwitch)(context.dispatcher)
        None
    }
    if (switched.contains(true)) {
      log.info("Projection " + spec.name + " switched to build " + b.record.number + " (version " + b.record.version + ")")
      b.ref ! Activate
      val old = active.filterNot(_.record.number == b.record.number)
      active = Some(b)
      building = None
      caughtUp = false
      builder = None
      blocked = None
      failedLogged = -1
      // C4: the build that owed a catch-up is replaced by one built from the store.
      if (catchUpDue || catchingUp.isDefined) {
        catchingUp.foreach(context.stop)
        catchingUp = None
        catchUpDue = false
        saveJobs()
      }
      old.foreach { o =>
        retiring += o.ref -> o.record
        if (o.subscribed && buses.nonEmpty) {
          removing += o.ref -> buses.keySet
          buses.keys.foreach(_ ! RemoveSubscriber(o.ref))
        } else o.ref ! Retire(active.map(_.ref))
      }
    } else if (switched.contains(false)) {
      log.error("Projection " + spec.name + ": build " + b.record.number + " is no longer the build in progress in the registry; it does not switch. " +
        "Another process changed the registry (a second application on this database?); the projection reads it again when it starts again")
      blocked = Some("caught up, but the registry no longer has it as the build in progress, so it does not switch: another process changed " +
        "the registry (a second application on this database?); start this application again")
    }
  }

  // No bus waits for the old instance any more: it hands its push subscriptions to the new one and stops.
  private def removedFrom(old: ActorRef, bus: ActorRef): Unit = removing.get(old).foreach { waiting =>
    val left = waiting - bus
    if (left.nonEmpty) removing += old -> left else {
      removing -= old
      if (retiring.contains(old)) old ! Retire(active.map(_.ref))
    }
  }

  // A bus that ended (its node left) is neither answered nor waited for.
  private def busEnded(bus: ActorRef): Unit = {
    buses -= bus
    unanswered -= bus
    removing.keys.toSeq.foreach(old => removedFrom(old, bus))
    unconfirmed = unconfirmed.map { case (instance, waiting) => instance -> (waiting - bus) }.filter(_._2.nonEmpty)
    runCovered()
  }

  // ************** Targeted rebuild (D63, R14)

  private def typesOf(target: RebuildTarget): Seq[AggregateType] = listeners.map(_._1).distinct.filter(t => target match {
    case RebuildTarget.OneType(aggregateType) => aggregateType == t
    case _ => true
  })

  // F192: never refused for work in progress. The active build rebuilds the target in its turn; a build in progress does it
  // too once it caught up, before it switches in. The requester is answered once the build that serves did it: a build
  // that does not serve yet does it before it does.
  private def rebuildTarget(target: RebuildTarget, requester: ActorRef): Unit = {
    val types = typesOf(target)
    if (types.isEmpty || serving.isEmpty) requester ! RebuildRefused(s"$target is not of an aggregate type the projection receives")
    else if (target.isInstanceOf[RebuildTarget.OneSpace] &&
      settings.eventStore.aggregatesOf(types, AggregateId(Long.MinValue), 1, AggregateScope.InSpace(SpaceId(-1))).nonEmpty)
      requester ! RebuildRefused("aggregates of " + types.map(_.simpleName).mkString(", ") + " have no space yet: run backfillSpaces first (F49)")
    else {
      val forBuild = building.filterNot(b => active.exists(_.ref == b.ref)).map(_.record.number)
      if (active.isDefined) addJob(Job(target, None, Vector(requester)))
      forBuild.foreach(n => addJob(Job(target, Some(n), if (active.isDefined) Vector.empty else Vector(requester))))
      saveJobs()
      runNextJob()
    }
  }

  // A job like one waiting (not running) is that one, with one more requester.
  private def addJob(job: Job): Unit = jobs.indexWhere(j => j.target == job.target && j.build == job.build) match {
    case -1 => jobs :+= job
    case i => jobs = jobs.updated(i, jobs(i).copy(requesters = jobs(i).requesters ++ job.requesters))
  }

  private def instanceOfJob(job: Job): Option[Instance] = job.build match {
    case None => active
    case Some(n) => building.filter(_.record.number == n)
  }

  // The next job that can run: the active build's at once, a build's once it caught up. A build's whose build is gone is
  // dropped: a later build reads the store as it is now.
  private def runNextJob(): Unit = if (targeted.isEmpty) {
    jobs = jobs.filter(j => instanceOfJob(j).isDefined || { j.requesters.foreach(_ ! RebuildRefused("the build it was for ended")); false })
    jobs.find(j => j.build.isEmpty || caughtUp && building.exists(_.record.number == j.build.get)).foreach { job =>
      jobs = jobs.filterNot(_ eq job)
      startJob(job)
    }
  }

  private def startJob(job: Job): Unit = instanceOfJob(job).foreach { instance =>
    val types = typesOf(job.target)
    targeted = Some(Targeted(job, types, 0, None))
    log.info("Projection " + spec.name + " rebuilds " + job.target + job.build.fold("")(n => " in build " + n))
    // An active build that serves its tables unchanged while another is built only clears the target: the code may not
    // fit its documents (ServeStale), and the new build has the target rebuilt before it switches in.
    if (job.build.isEmpty && building.isDefined && spec.whileBuilding == ServeStale) instance.ref ! ServeUnchanged
    val (eventStore, scope) = (settings.eventStore, scopeOf(job.target))
    // F112: listed by the projection when it resets, after the deliveries it took before.
    instance.ref ! ResetForRebuild(job.target, () => Iterator.unfold(AggregateId(Long.MinValue)) { after =>
      val page = eventStore.aggregatesOf(types, after, 1000, scope)
      page.lastOption.map(last => (page.map(_.aggregateId), last.aggregateId))
    }.flatten.toVector)
  }

  // The jobs, the running one first, as lines: "aggregate:12", or "build 3 aggregate:12" for a build's.
  private def saveJobs(): Unit = logged("could not save its targeted rebuilds in the registry; one a stop interrupts is lost") {
    val all = (if (catchUpDue || catchingUp.isDefined) Vector(CatchUpMark) else Vector.empty) ++
      (targeted.map(_.job).toVector ++ jobs).map(j => j.build.fold("")(n => "build " + n + " ") + encode(j.target))
    registry.setPendingTarget(spec.name, if (all.isEmpty) None else Some(all.mkString("\n")))
  }

  private def decodeJob(line: String): Option[Job] =
    if (line.startsWith("build ")) line.stripPrefix("build ").split(" ", 2) match {
      case Array(n, target) => Try(n.toInt).toOption.flatMap(build => decode(target).map(Job(_, Some(build), Vector.empty)))
      case _ => None
    } else decode(line).map(Job(_, None, Vector.empty))

  private def scopeOf(target: RebuildTarget): AggregateScope = target match {
    case RebuildTarget.OneAggregate(id) => AggregateScope.Only(Set(id))
    case RebuildTarget.OneType(_) => AggregateScope.All
    case RebuildTarget.OneSpace(spaceId) => AggregateScope.InSpace(spaceId)
  }

  // F202: the active build takes what was committed while it served unchanged, by a reconciliation of every aggregate of
  // its types: the deliveries it acknowledged then were never applied. C4: recorded in the registry (the first line of
  // the pending targets), so a stop meanwhile has it run again at the next start. F311: first it forgets the aggregates
  // deleted for good meanwhile, which no reconciliation of the store's aggregates finds.
  private def catchUp(): Unit = if (catchUpDue && building.isEmpty && catchingUp.isEmpty) active.foreach { a =>
    catchUpDue = false
    log.warning("Projection " + spec.name + ": the active build served unchanged while an abandoned build was built; it catches up")
    catchingUp = Some(context.watch(context.actorOf(Props(new DeletedSweep(a.ref, a.record.subscriber, settings.eventStore, settings.subscriptionsState,
      self)).withDispatcher(BlockingDispatcher.id), childName("catch-up-deleted", a.record.number))))
  }

  private def reconcile(): Unit = if (building.isEmpty) active.foreach { a =>
    catchingUp = Some(context.watch(context.actorOf(Props(new ProjectionBuilder(a.ref, a.record.subscriber, BuildPlan(listeners), settings.eventStore,
      settings.subscriptionsState, runtime.sources, ReconcileOnly, self, settings.builder, Some(AggregateScope.All), Some(failuresOf(a.record)))).withDispatcher(BlockingDispatcher.id),
      childName("catch-up", a.record.number))))
  }

  private def startTargetedBuilder(): Unit = for (t <- targeted; instance <- instanceOfJob(t.job)) {
    val plan = BuildPlan(listeners.filter { case (aggregateType, _) => t.types.contains(aggregateType) })
    val builder = context.watch(context.actorOf(Props(new ProjectionBuilder(instance.ref, instance.record.subscriber, plan, settings.eventStore,
      settings.subscriptionsState, runtime.sources, NoPositions, self, settings.builder, Some(scopeOf(t.target)), Some(failuresOf(instance.record)),
      reportStatus = true)).withDispatcher(BlockingDispatcher.id)))
    targeted = Some(t.copy(builder = Some(builder)))
  }

  // A job left in the registry runs again at the next start, which repeats a finished rebuild harmlessly.
  private def targetRebuilt(): Unit = targeted.foreach { t =>
    log.info("Projection " + spec.name + " rebuilt " + t.target + t.job.build.fold("")(n => " in build " + n))
    targeted = None
    saveJobs()
    t.job.requesters.foreach(_ ! AggregatesRebuilt(t.target, t.aggregates))
    runNextJob()
    trySwitch()
  }

  private def logged(what: String)(work: => Unit): Unit = try work catch {
    case NonFatal(e) => log.error(e, "Projection " + spec.name + " " + what)
  }

  private def rebuild(): Unit = (building, targeted.map(_.job).orElse(jobs.headOption)) match {
    case (Some(b), _) => sender() ! RebuildRefused("build " + b.record.number + " is in progress")
    case (_, Some(j)) => sender() ! RebuildRefused("the rebuild of " + j.target + " is in progress")
    case _ =>
      val b = instanceOf(startBuild())
      building = Some(b)
      log.info("Projection " + spec.name + " is built again on request (build " + b.record.number + ")")
      connect()
      // C3: the active build leaves the buses only once each of them delivers to the new one.
      if (spec.whileBuilding == ServeStale) covered(() => if (building.exists(n => !active.exists(_.ref == n.ref))) serveUnchanged())
      sender() ! RebuildStarted(b.record.number)
  }

  // F153: as when a start finds a build in progress, the active build serves its tables unchanged while the new one is
  // built. It leaves the buses after the new build joined them (connect), so every event has a subscriber that takes it.
  private def serveUnchanged(): Unit = active.filter(_.subscribed).foreach { a =>
    buses.keys.foreach(_ ! RemoveSubscriber(a.ref))
    a.ref ! ServeUnchanged
    active = Some(a.copy(subscribed = false))
  }

  private def terminated(ref: ActorRef): Unit = if (buses.contains(ref) || unanswered.contains(ref)) busEnded(ref) else {
    reports -= ref
    retiring.remove(ref) match {
      case Some(retired) => drop(retired)
      case None if catchingUp.contains(ref) =>
        log.warning("Projection " + spec.name + ": the active build's catch-up stopped" + causeOf(ref) + "; it runs again in " + settings.restartAfter)
        catchingUp = None
        catchUpDue = true
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, CatchUp)(context.dispatcher)
      case None if targeted.exists(_.builder.contains(ref)) =>
        log.warning("Projection " + spec.name + ": the rebuild of " + targeted.get.target + " stopped" + causeOf(ref) + "; it runs again in " + settings.restartAfter)
        targeted = targeted.map(_.copy(builder = None))
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, RunTargetedBuilder)(context.dispatcher)
      case None if builder.contains(ref) =>
        builder = None
        if (!caughtUp) {
          log.warning("Projection " + spec.name + ": the builder of build " + building.map(_.record.number).getOrElse("-") + " stopped" + causeOf(ref) +
            "; it continues in " + settings.restartAfter)
          troubled("the builder", ref)
          runtime.slots ! ReleaseBuildSlot
          context.system.scheduler.scheduleOnce(settings.restartAfter, runtime.slots, RequestBuildSlot(spec.priority))(context.dispatcher, self)
        }
      case None if building.exists(_.ref == ref) && !active.exists(_.ref == ref) =>
        // The build's instance stopped by itself (its stores could not be made): the active build serves on (D57), and
        // the build starts again in a new instance after a wait.
        log.error("Projection " + spec.name + ": the instance of build " + building.get.record.number + " stopped" + causeOf(ref) + "; it starts again in " +
          settings.restartAfter)
        troubled("the build's instance", ref)
        if (building.exists(_.subscribed)) replaced :+= ref
        builder.foreach(context.stop)
        builder = None
        // Its targeted rebuild runs again once the new instance caught up.
        targeted.filter(_.job.build.contains(building.get.record.number)).foreach { t =>
          t.builder.foreach(context.stop)
          jobs = t.job +: jobs
          targeted = None
          runNextJob()
        }
        caughtUp = false
        buildStopped = true
        runtime.slots ! ReleaseBuildSlot
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, RestartBuild)(context.dispatcher)
      case None if (active ++ building).exists(_.ref == ref) =>
        // The active instance stopped by itself: every instance starts again after a wait. The bus keeps their
        // subscriptions as stopped subscribers meanwhile, so no event leaves the outbox without them (F110).
        log.error("Projection " + spec.name + ": the instance that serves stopped" + causeOf(ref) + "; the projection answers nothing until it starts again, in " +
          settings.restartAfter)
        troubled("the instance that serves", ref)
        (active ++ building).toSeq.distinct.foreach { i =>
          if (i.subscribed) replaced :+= i.ref
          if (i.ref != ref) context.stop(i.ref)
        }
        (builder ++ targeted.flatMap(_.builder)).foreach(context.stop)
        // The registry keeps the jobs: they run again at the start; their requesters are answered now.
        (targeted.map(_.job) ++ jobs).foreach(j => j.requesters.foreach(_ ! RebuildRefused("the projection restarts; the rebuild of " + j.target + " runs again then")))
        targeted = None
        jobs = Vector.empty
        runtime.slots ! ReleaseBuildSlot
        active = None
        building = None
        builder = None
        caughtUp = false
        buildStopped = false
        unconfirmed = Map.empty
        whenCovered = Vector.empty
        context.become(guarded(starting))
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, Start)(context.dispatcher)
      case None => ()
    }
  }

  // A retired build's tables, subscription versions and failures go (F94). Its versions and failures first: a stop between
  // the two leaves the build in the registry, which is dropped at the next start (F116).
  private def drop(retired: BuildRecord): Unit =
    try {
      settings.subscriptionsState.clearSubscriptionsInfo(retired.subscriber)
      settings.eventStore.clearBuildRestoreFailures(spec.name, retired.number) // CR-4
      registry.drop(spec.name, retired.number)
      log.info("Projection " + spec.name + ": build " + retired.number + " is dropped")
      if (serving.isDefined) dropOrphans()
    } catch {
      case NonFatal(e) => log.error(e, "Projection " + spec.name + ": build " + retired.number + " could not be dropped; its tables stay until " +
        "the projection starts again, which drops it (a table of its own that something else depends on or holds a lock on keeps it from that)")
    }

  // F353: the tables and sequences named after the projection's stores that no build records are dropped: at the start,
  // once the serving instance made its stores (so their names are recorded), and after each build dropped. Each group of
  // one suffix needs a proof that it was this projection's, as the names alone may be another's:
  // - a build's suffix (a build the registry forgot): the subscription versions stored under that build's subscriber, or
  //   tables without rows;
  // - no suffix (0.12's names, where the projection was built anew instead of adopted): a trace of 0.12, its recorded
  //   version or the subscriptions of its class.
  // The subscriber's rows go with the tables: left behind, they would make a later build of the same suffix skip every
  // aggregate they name. A group without proof stays, and is named in the log.
  private def dropOrphans(): Unit = logged("could not look for the tables no build records; it looks again at its next start") {
    val orphans = registry.orphans(spec.name)
    if (orphans.nonEmpty && !settings.dropOrphans)
      log.warning("Projection " + spec.name + ": no build records " + orphans.map(_.objectName).mkString(", ") +
        ", named after its stores; they stay, as dropOrphans is off")
    else if (orphans.nonEmpty) {
      lazy val legacy = registry.legacyVersions().projections.contains(spec.name) || settings.subscriptionsState.hasSubscriptions(spec.legacySubscriber)
      orphans.groupBy(_.suffix).toSeq.sortBy(_._1).foreach { case (suffix, group) =>
        val subscriber = if (suffix.isEmpty) spec.legacySubscriber else ProjectionRegistry.subscriber(spec.name, suffix)
        val names = group.map(_.objectName).mkString(", ")
        val proof = if (suffix.isEmpty) legacy else settings.subscriptionsState.hasSubscriptions(subscriber) || group.forall(_.empty)
        if (!proof)
          log.warning("Projection " + spec.name + ": no build records " + names + ", named after its stores; they stay, as nothing shows they " +
            "were its own (" + (if (suffix.isEmpty) "0.12 left no trace of the projection" else "they hold rows, and no subscriptions of " +
            subscriber + " are stored") + "). Drop them by hand if they are not another's")
        else {
          val left = group.filterNot { orphan =>
            try {
              val dropped = registry.dropOrphan(orphan)
              if (dropped) log.warning("Projection " + spec.name + " dropped the " + (if (orphan.sequence) "sequence " else "table ") + orphan.objectName +
                ", named after its stores, which no build records (F353): " + (if (suffix.isEmpty) "0.12's" else "left by a build the registry does not have"))
              dropped
            } catch {
              case NonFatal(e) =>
                log.error("Projection " + spec.name + " could not drop " + orphan.objectName + ", which no build records (F353): " +
                  Errors.describe(e) + "; it tries again at its next start")
                false
            }
          }
          if (left.isEmpty) settings.subscriptionsState.clearSubscriptionsInfo(subscriber)
        }
      }
    }
  }

  private def describe: String =
    "serves build " + active.map(a => s"${a.record.number} (version ${a.record.version})").getOrElse("-") +
      building.map(b => s", builds ${b.record.number} (version ${b.record.version})").getOrElse("")
}
