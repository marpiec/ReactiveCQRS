package io.reactivecqrs.core.rebuild

import java.net.URLEncoder
import java.time.Instant

import io.reactivecqrs.api.{AggregateContext, AggregateType, MessageTooLargeException}
import io.reactivecqrs.api.id.{AggregateId, SpaceId}
import io.reactivecqrs.core.cluster.{Members, Singletons}
import io.reactivecqrs.core.delivery.DeliveryContents
import io.reactivecqrs.core.eventbus.EventsBusActor._
import io.reactivecqrs.core.eventstore.{AggregateScope, EventStoreState, PostgresEventStoreState, RestoreFailureSource}
import io.reactivecqrs.core.metrics.ReactiveMetrics
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.ProjectionBuilder._
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._
import io.reactivecqrs.core.util.{BlockingDispatcher, DatabaseFailure, MyActorLogging, SchemaLock}
import org.apache.pekko.actor.{Actor, ActorContext, ActorRef, ActorRefFactory, ActorSystem, Cancellable, OneForOneStrategy, Props, Stash, Status, SupervisorStrategy, Terminated}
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
  * @param dropRetryAfter when a drop of a retired build that failed is tried again; the projection serves meanwhile
  * @param repairsAtOnce how many projections may at the same time rebuild a type or an organization in place, or catch up
  *                      after an abandoned build; the others wait, the smaller work first (B4). Apart from `buildsAtOnce`,
  *                      so none waits for a full build; the rebuild of one aggregate never waits
  * @param handoverWithin at a switch, how long the replaced build may take to finish what the event buses sent it before
  *                       it is made to stop (F406). Push subscribers get no update of the new build before that
  */
case class ProjectionsSettings(eventStore: EventStoreState, subscriptionsState: SubscriptionsState, registry: ProjectionRegistry,
                               contexts: Seq[AggregateContext[_]], builder: BuilderSettings = BuilderSettings(),
                               buildsAtOnce: Int = 2, restartAfter: FiniteDuration = 10.seconds, holdBuilds: Option[BuildHold] = None,
                               dropOrphans: Boolean = true, dropRetryAfter: FiniteDuration = 10.minutes, repairsAtOnce: Int = 2,
                               handoverWithin: FiniteDuration = 30.seconds)

/**
  * CR-2, D89: full builds of managed projections (their bulk passes, which read the whole store) wait while `heldBy`
  * answers why they must, asked every `checkEvery` while a build waits, on the builds' dispatcher; once it answers None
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
  // A6: the threads that read a build's aggregates take connections too.
  BlockingDispatcher.checkPool(system, settings.buildsAtOnce * settings.builder.restoreThreads)
  sources.foreach { case (aggregateType, source) => DeliveryContents(system).register(aggregateType, settings.eventStore, source.restorer) } // F365
  private[rebuild] val contextVersions: Map[String, Int] = settings.contexts.map(c => c.aggregateType.typeName -> c.version).toMap
  private[rebuild] val slots: ActorRef = actors.actorOf(Props(new BuildSlots(settings.buildsAtOnce, settings.holdBuilds)))
  private[rebuild] val repairs: ActorRef = actors.actorOf(Props(new BuildSlots(settings.repairsAtOnce)))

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
    val props = Props(new ProjectionSupervisor(spec, create, this)).withDispatcher(BlockingDispatcher.projections)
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
      Try(system.scheduler.scheduleOnce(10.seconds)(retire(name))(system.dispatchers.lookup(BlockingDispatcher.builds))) // none once the system stops
    } else SchemaLock {
      val builds = settings.registry.builds(name)
      settings.registry.deactivate(name)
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
    * `heldBy`: while full builds are held (CR-2), why; the build in progress then waits to start its bulk pass.
    * `waitsFor`, since `waitsSince`: what else keeps it from moving on (O1). `activeWork`: what the active build still does
    * to its own tables; the projection is up to date once there is neither a build in progress nor such work.
    * `notDropped`: tables that stay though nothing needs them; they keep nothing from being up to date. */
  case class Builds(name: String, active: Option[BuildRecord], building: Option[BuildRecord], caughtUp: Boolean, heldBy: Option[String] = None,
                    waitsFor: Option[BuildWait] = None, waitsSince: Option[Instant] = None, activeWork: Option[ActiveWork] = None,
                    notDropped: Seq[NotDropped] = Nil)

  /** O1: what the build in progress waits for while its builder does not run: before its bulk pass, or, caught up, before
    * it replaces the active build. A failure that is tried again by itself is `BuildStatus.retrying`. The list is closed:
    * a host that says each in its own words is told by the compiler of a new one. */
  sealed trait BuildWait
  object BuildWait {
    /** As many builds run as may at once (`ProjectionsSettings.buildsAtOnce`): it starts in its turn. */
    case object Turn extends BuildWait
    /** Full builds are held (CR-2), for `why`. */
    case class Hold(why: String) extends BuildWait
    /** It caught up with failed subscriptions: `failed` gave up and need an operator (`ToBuildInProgress` with
      * `RetryAllFailedSubscriptions`, `RetryFailedSubscription`, `SkipFailedVersion` or `SkipAggregate`), `retrying` are
      * tried again by themselves, some because of the database (`database`). */
    case class FailedRecords(failed: Int, retrying: Int, database: Option[DatabaseWait]) extends BuildWait
    /** It caught up; `count` rebuilds of parts of it, asked for meanwhile, run first. `failure`: what the one at work
      * last failed with; it is tried again. */
    case class TargetedRebuilds(count: Int, failure: Option[String]) extends BuildWait
    /** The event buses of these nodes did not confirm its subscriptions yet; they are asked again. */
    case class BusConfirmation(nodes: Seq[String]) extends BuildWait
    /** It caught up, but another process changed the registry, which no longer has it as the build in progress. The
      * application has to start again. */
    case object ChangedRegistry extends BuildWait
    /** The application gave no aggregate context of these types (`ProjectionsSettings.contexts`): it cannot be built. */
    case class MissingContext(types: Seq[String]) extends BuildWait
  }

  /** O1: what the build that serves is still doing to its own tables. */
  sealed trait ActiveWork
  object ActiveWork {
    /** It may still hold aggregates that were deleted for good while an abandoned build was built, as it could not clear
      * them (`clearForRebuild`): it has to be built again (`RebuildProjection`), and no purge runs before. None of this once
      * a build is in progress. */
    case class ReplacementRequired(reason: String) extends ActiveWork
    /** It takes what it missed while an abandoned build was built (C4); `failure`: what that last stopped with; it runs again.
      * `waitsTurn`: as many projections do such work as may at once (`ProjectionsSettings.repairsAtOnce`). */
    case class CatchingUp(failure: Option[String], waitsTurn: Boolean = false) extends ActiveWork
    /** It rebuilds `target` in place, and `waiting` others after it; `failure`: what it last failed with; it is tried again.
      * `waitsTurn`: as with `CatchingUp`; what serves is unchanged until then. */
    case class RebuildingPart(target: RebuildTarget, waiting: Int, failure: Option[String], waitsTurn: Boolean = false) extends ActiveWork
  }

  /** O1: tables and sequences that stay in the database though no build needs them: of the retired build `build`, or, with
    * none, of no build the registry has. `bytes`: the disk space they take. */
  case class NotDropped(build: Option[Int], objects: Seq[String], bytes: Long, why: StaysBecause, since: Instant)
  /** Why tables that no build needs stay. */
  sealed trait StaysBecause
  object StaysBecause {
    /** The drop failed, and is tried again; `kind`: the code of the `DatabaseFailure`, when it was one. */
    case class DropFailed(error: String, kind: Option[String]) extends StaysBecause
    /** Nothing shows that they are the projection's own: someone has to look, and drop them by hand. */
    case class NotKnownAsIts(why: String) extends StaysBecause
    /** `ProjectionsSettings.dropOrphans` is off. */
    case object DropIsOff extends StaysBecause
  }

  /** `priority`: the waiting request with the highest one is granted first (D99). */
  private[rebuild] case class RequestBuildSlot(priority: Int = 0)
  private[rebuild] case object BuildSlotGranted
  private[rebuild] case object ReleaseBuildSlot
  /** To a supervisor whose request waits: why it is held (CR-2), or None once the hold is over. */
  private[rebuild] case class BuildSlotHeld(heldBy: Option[String])

  // What a projection's supervisor is stopped by and tries again; `kind`: the code of a `DatabaseFailure`.
  private case class Trouble(what: String, since: Instant, kind: Option[String])

  private case object Start
  private case object AskForSlot
  private case object CheckSwitch
  private case object RetryTargeted
  private case object CatchUp
  private case object ReadJobs
  private case object ConfirmSubscriptions
  private case class RemoveNow(retired: ActorRef) // F406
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
    val blocking = context.system.dispatchers.lookup(BlockingDispatcher.builds)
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

/** The position of a build in the registry (D61), for one builder: each save adds the time since the one before it, or
  * since the builder was made, to the build's (O4). */
private[rebuild] class RegistryBuildPositions(registry: ProjectionRegistry, name: String, build: Int) extends BuildPositions {
  private var countedTo = System.nanoTime()
  override def read(): BuildPosition = registry.projection(name).flatMap(p => (p.building ++ p.active).find(_.number == build))
    .map(_.position).getOrElse(BuildPosition.Start)
  override def save(position: BuildPosition): Unit = {
    val worked = (System.nanoTime() - countedTo) / 1000000
    registry.savePosition(name, build, position, worked)
    countedTo += worked * 1000000
  }
}

/**
  * The supervisor of one managed projection (D57, D70): it reads the registry, runs an instance of the projection for
  * the active build and one for the build in progress (each with its own tables and subscriptions), forwards every
  * other message to the instance that serves, builds through a `ProjectionBuilder` and switches. JDBC runs on its thread:
  * it is created on the projections' dispatcher.
  */
class ProjectionSupervisor(spec: ProjectionSpec, create: ProjectionBuild => ProjectionActor, runtime: Projections)
  extends Actor with Stash with MyActorLogging {

  private val settings = runtime.settings
  private val registry = settings.registry

  private case class Instance(record: BuildRecord, ref: ActorRef, subscribed: Boolean)
  // F192: a targeted rebuild to do: of the active build (`build` None), or of the build in progress (its number) once it
  // caught up, before it switches in, as its bulk pass may have read the aggregates before they changed. Kept in the
  // registry until done, so a stop loses none; `requesters` are answered when it is done. `failed` (F390): what its last
  // reset failed with, when others were let past it.
  private case class Job(target: RebuildTarget, build: Option[Int], requesters: Vector[ActorRef], failed: Option[String] = None)
  // `resetFailed` (F283): what the instance's last reset for it failed with; `failure`: what its builder last stopped with.
  // Either is tried again after a wait (`retry`: Resting), once it has its turn if it needs one (`AwaitsTurn`, F373).
  // `on`: the instance it is done on; an answer of another one, replaced meanwhile, is not its (F389).
  private case class Targeted(job: Job, on: ActorRef, types: Seq[AggregateType], aggregates: Int, builder: Option[ActorRef], resetFailed: Option[String] = None,
                              failure: Option[String] = None, retry: Option[Retry] = None) {
    def target: RebuildTarget = job.target
  }
  private sealed trait Retry
  private case object Resting extends Retry
  private case object AwaitsTurn extends Retry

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
  private var positions = Option.empty[RegistryBuildPositions] // its
  private var caughtUp = false
  private var recordsRead = 0L // by the build that caught up
  private val retiring = mutable.Map[ActorRef, BuildRecord]()
  private var retiredAt = Map[Int, Instant]() // when a build that is not dropped yet was replaced
  private var targeted: Option[Targeted] = None // the job running
  // F202: a build was abandoned, while which the active build may have served unchanged (ServeStale): it catches up.
  private var catchUpDue = false
  private var catchUpRests = false // it failed, and waits before it is tried again
  private var catchingUp: Option[ActorRef] = None
  private var jobs = Vector[Job]() // the jobs waiting, in order
  private var jobsRead = false // F370: whether the jobs a stop interrupted were read; until then the registry's stay as they are
  // B4: a turn to rebuild a type or an organization in place, or to catch up: one for all of this projection's such work.
  private var turnAsked = false
  private var turnHeld = false
  private var buildStopped = false // the build's instance stopped by itself; a new one starts after a wait
  private var slotAsked = false // F391: a grant is for the request before it only; one asked for before a restart is not
  private var startedNumber = Option.empty[Int] // F394: the build whose start in the registry failed, though it may be there
  private var switchCheck = Option.empty[Cancellable] // F399: one at a time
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
  // when, and the kind of failure when it was the database's; and what the child that stopped last failed with, if it failed.
  private var trouble = Option.empty[Trouble]
  private var lastTrouble = Option.empty[(Instant, Instant)] // since when, and when it ended: what fails again at once goes on
  private var childFailure = Option.empty[(ActorRef, Throwable)]
  // F356, O1: what the build in progress waits for is read off the state (`waitsNow`); these three are known only from an
  // answer or a check. Since when it waits for the same thing is kept, as nothing else tells it.
  private var missingContexts = Seq.empty[String]
  private var registryChanged = false
  private var failedRecords = Option.empty[BuildWait.FailedRecords]
  private var waits = Option.empty[(BuildWait, Instant)]
  private var failedLogged = -1 // the number of failed subscriptions last logged, so the line is not repeated every 30 s
  private var catchUpFailure = Option.empty[String]
  private var refusedSweep = Option.empty[String]
  // B5: what was retired or belongs to no build is dropped by a child on a thread of its own.
  private lazy val retirement = context.actorOf(Props(new Retirement(spec, settings, self)).withDispatcher(BlockingDispatcher.builds), childName("retirement", 0))
  private var dropping = Set[Int]() // the builds it drops, or tries again to
  private var undropped = Map[Int, NotDropped]() // of these, those it could not drop yet
  private var orphansLeft = Seq.empty[NotDropped]

  // AR7: an instance that fails to start (its stores cannot be made) is stopped, not restarted, and the projection
  // starts again after a wait.
  override val supervisorStrategy: SupervisorStrategy = OneForOneStrategy() { case e =>
    childFailure = Some((sender(), e))
    SupervisorStrategy.Stop
  }

  // The build waits to start again after `what` stopped: said in its status, with the failure `stopped` ended with.
  private def troubled(what: String, stopped: ActorRef): Unit =
    inTrouble(what + " stopped" + causeOf(stopped) + "; it starts again in " + settings.restartAfter, childFailure.filter(_._1 == stopped).map(_._2))

  private def inTrouble(what: String, failure: Option[Throwable]): Unit = {
    val goesOn = lastTrouble.filter(_._2.isAfter(Instant.now.minusMillis(3 * settings.restartAfter.toMillis))).map(_._1)
    trouble = Some(Trouble(what, trouble.map(_.since).orElse(goesOn).getOrElse(Instant.now), failure.flatMap(DatabaseFailure.of).map(_.code)))
  }

  private def troubleOver(): Unit = {
    trouble.foreach(t => lastTrouble = Some(t.since -> Instant.now))
    trouble = None
  }

  // What the child that stopped failed with, for the log line and the status: the strategy's own line is Pekko's.
  private def causeOf(stopped: ActorRef): String = childFailure.collect { case (`stopped`, failure) => ": " + Errors.describe(failure) }.getOrElse("")

  // O1: what the build in progress waits for now; None while its builder runs, while it is in trouble (which its status
  // says), and for the moment in which its instance answers whether it has failures.
  private def waitsNow: Option[BuildWait] = building.filter(_ => trouble.isEmpty && !buildStopped).flatMap { _ =>
    def notConfirmed = if (unconfirmed.isEmpty) None else Some(BuildWait.BusConfirmation(unconfirmed.values.flatten.map(nodeOf).toSeq.distinct.sorted))
    if (missingContexts.nonEmpty) Some(BuildWait.MissingContext(missingContexts))
    else if (registryChanged) Some(BuildWait.ChangedRegistry)
    else if (caughtUp && buildJobsWaiting) Some(BuildWait.TargetedRebuilds((targeted.map(_.job) ++ jobs).count(_.build.isDefined),
      targeted.filter(_.job.build.isDefined).flatMap(_.resetFailed)))
    else if (caughtUp) notConfirmed.orElse(failedRecords)
    else if (builder.isDefined) None
    else notConfirmed.orElse(Some(heldBy.fold[BuildWait](BuildWait.Turn)(BuildWait.Hold)))
  }

  // The bus's node; this one's own bus has no host in its path.
  private def nodeOf(bus: ActorRef): String = Members(context.system).nameOf(bus)

  private def activeWork: Option[ActiveWork] = {
    val waiting = jobs.filter(_.build.isEmpty)
    refusedSweep.filter(_ => building.isEmpty).map(ActiveWork.ReplacementRequired)
      .orElse(targeted.filter(_.job.build.isEmpty).map(t => ActiveWork.RebuildingPart(t.target, waiting.size, t.resetFailed.orElse(t.failure), t.retry.contains(AwaitsTurn))))
      .orElse(if (building.isEmpty && (catchUpDue || catchingUp.isDefined)) Some(ActiveWork.CatchingUp(catchUpFailure, turnAsked)) else None)
      .orElse(waiting.headOption.map(j => ActiveWork.RebuildingPart(j.target, waiting.size - 1, None, turnAsked)))
      .filter(_ => active.isDefined)
  }

  // Since when: a wait that only changed its numbers goes on.
  private def noteWait(): Unit = waits = waitsNow.map(now => now -> waits.filter(_._1.getClass == now.getClass).fold(Instant.now)(_._2))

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
      if (building.isDefined || waits.isDefined) noteWait()
      if ((turnHeld || turnAsked) && !needsTurn) giveTurnBack()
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
      troubleOver()
      logged("could not record which aggregate types it receives")(serving.foreach(s => saveTypes(s.record)))
      try rebuildForChangedContexts() catch {
        case NonFatal(e) if active.isDefined =>
          log.error(e, "Projection " + spec.name + " could not rebuild for changed contexts. The active build serves until the next start")
        case NonFatal(e) => retryStart("its first build could not be replaced after a context change", e)
      }
      if (serving.isDefined) startServing()
    case GetSubscriptionRequests(registered) => asked(sender(), registered) // answered once the instances are known
    case Terminated(ref) => terminated(ref)
    // F356: GetBuilds waits until the registry is known, but startup status is available immediately.
    case GetBuildStatus => sender() ! inTroubleNow(BuildStatus("Starting", 0, 0, 0, 0, 0))
    case Retirement.Dropped(build) => dropped(build)
    case Retirement.CouldNotDrop(what) => what.build.foreach(build => undropped += build -> what)
    case Retirement.OrphansLeft(left) => orphansLeft = left
    case BuildSlotGranted => sender() ! ReleaseBuildSlot // F391: asked for before the instance that serves stopped
    case _ => stash()
  }

  private def inTroubleNow(status: BuildStatus): BuildStatus =
    status.copy(retrying = trouble.map(_.what), retryingSince = trouble.map(_.since), retryingKind = trouble.flatMap(_.kind))

  private def startServing(): Unit = {
    connect()
    retirement ! Retirement.DropOrphans
    context.become(guarded(running))
    unstashAll()
    readJobs()
    catchUp()
  }

  // The targeted rebuilds a stop interrupted run again; those of a build that is no longer in progress are not needed: a
  // later build reads the store as it is now. F370: while they cannot be read, the registry's are not written over.
  private def readJobs(): Unit = if (!jobsRead) try {
    val interrupted = registry.projection(spec.name).flatMap(_.pendingTarget).toVector.flatMap(_.split("\n")).flatMap(decodeJob)
      .filter(_.build.forall(n => building.exists(_.record.number == n)))
    val asked = jobs
    jobs = Vector.empty
    (interrupted ++ asked).foreach(addJob)
    jobsRead = true
    saveJobs()
    runNextJob()
  } catch {
    case NonFatal(e) =>
      log.error(e, "Projection " + spec.name + " could not read its pending targeted rebuilds; it tries again in " + settings.restartAfter)
      context.system.scheduler.scheduleOnce(settings.restartAfter, self, ReadJobs)(context.dispatcher)
  }

  private def retryStart(reason: String, e: Throwable): Unit = {
    log.error(e, "Projection " + spec.name + ": " + reason + "; trying again in " + settings.restartAfter)
    inTrouble(reason + " (" + Errors.describe(e) + "); it tries again in " + settings.restartAfter, Some(e))
    (active ++ building).foreach(i => context.stop(i.ref))
    active = None
    building = None
    unconfirmed = Map.empty
    whenCovered = Vector.empty
    nothingWaited()
    context.become(guarded(starting))
    context.system.scheduler.scheduleOnce(settings.restartAfter, self, Start)(context.dispatcher)
  }

  private def nothingWaited(): Unit = {
    missingContexts = Nil
    registryChanged = false
    failedRecords = None
    failedLogged = -1
  }

  private def asked(bus: ActorRef, registered: ActorRef): Unit = {
    context.watch(bus)
    unanswered += bus -> registered
  }

  private def decideBuilds(): Unit = {
    var registered = registry.projection(spec.name).getOrElse(adoptOrBuild())
    // A build of a version the code no longer has is superseded.
    UpdatePlan.superseded(registered, spec.version).foreach { stale =>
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
    refusedSweep = None // recheck on restart, including after deploying clearForRebuild
    if (UpdatePlan.versionChanged(registered, spec.version)) {
      startBuild()
      registered = registry.projection(spec.name).get
    }
    // F116: a build retired or abandoned before a stop let it be dropped is dropped now; F400: one whose instance still
    // takes deliveries, once it stopped.
    val kept = (registered.active ++ registered.building ++ retiring.values).map(_.number).toSet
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
      val adopted = UpdatePlan.adopted(ProjectionCode(spec.name, spec.version, spec.legacySubscriber), runtime.contextVersions, legacy)
      registry.adopt(spec.name, adopted.version, adopted.subscriber, adopted.contexts)
      log.info("Projection " + spec.name + ": the read model 0.12 built is adopted as build 0, at version " + adopted.version)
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
  // F394: a start that committed although its caller saw a failure is found done when it is tried again (as F235).
  private def startBuild(): BuildRecord = {
    val started = startedNumber.flatMap(n => registry.projection(spec.name).flatMap(_.building).filter(_.number == n)).getOrElse(startNextBuild())
    startedNumber = None
    started
  }

  private def startNextBuild(): BuildRecord = {
    val (number, suffix) = registry.nextBuild(spec.name, spec.version)
    val subscriber = ProjectionRegistry.subscriber(spec.name, suffix)
    if (settings.subscriptionsState.hasSubscriptions(subscriber))
      log.warning("Projection " + spec.name + ": subscription versions of a build the registry does not have were stored under " + subscriber +
        "; they are cleared, so build " + number + " applies every event (F354)")
    settings.subscriptionsState.clearSubscriptionsInfo(subscriber)
    settings.eventStore.clearBuildRestoreFailures(spec.name, number)
    startedNumber = Some(number)
    registry.startBuild(spec.name, spec.version, runtime.contextVersions)
  }

  // The types the projection's listeners receive, `true` for those whose states they do.
  private def received: Map[String, Boolean] = listeners.groupMapReduce(_._1.typeName)(_._2 != SubscriptionType.EVENTS)(_ || _)

  // O4: a plan of a later update reads them, as it has no instance to ask.
  private def saveTypes(record: BuildRecord): Unit = if (record.types != received) registry.saveTypes(spec.name, record.number, received)

  private def instanceOf(record: BuildRecord): Instance = {
    val build = new ProjectionBuild(record, registry, current = record.version == spec.version)
    val ref = context.watch(context.actorOf(Props(create(build)).withDispatcher(BlockingDispatcher.projections), childName("build", record.number)))
    ref ! BindSubscriber(record.subscriber)
    Instance(record, ref, subscribed = false)
  }

  // D63: a build records the context versions it was built with; the projection is built again when a context whose
  // states it receives changed.
  private def rebuildForChangedContexts(): Unit = building.orElse(active).foreach { candidate =>
    val changed = UpdatePlan.changedContexts(candidate.record, runtime.contextVersions, received.collect { case (t, true) => t }.toSet)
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
    runningBuild.foreach(_ => covered(() => askForSlot()))
  }

  private def askForSlot(): Unit = if (runningBuild.isDefined && builder.isEmpty) {
    troubleOver() // from here it waits for its turn, or runs
    slotAsked = true
    runtime.slots ! RequestBuildSlot(spec.priority)
  }

  private def covered(action: () => Unit): Unit = if (unconfirmed.isEmpty) action() else whenCovered :+= action

  private def runCovered(): Unit = if (unconfirmed.isEmpty) {
    val waiting = whenCovered
    whenCovered = Vector.empty
    waiting.foreach(_())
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
    case AskForSlot => if (!caughtUp) covered(() => askForSlot()) // C3: also where the serving instance started again meanwhile
    case BuildSlotHeld(reason) => heldBy = reason
    case BuildSlotGranted if sender() == runtime.repairs => if (turnAsked) {
      turnAsked = false
      turnHeld = true
      retryTargeted()
      runNextJob()
      catchUp()
    }
    case BuildSlotGranted =>
      heldBy = None
      if (slotAsked && runningBuild.isDefined && builder.isEmpty) startBuilder()
      else if (builder.isEmpty) releaseSlot() // nothing to build any more, or not yet
    case RestartBuild => if (buildStopped) building.foreach { stopped =>
      buildStopped = false
      building = Some(instanceOf(stopped.record))
      connect()
    }
    case DeletedSweep.Swept(removed, refused) if catchingUp.contains(sender()) =>
      refusedSweep = refused.map(why => "it may still show records that were deleted for good, as it cannot clear them (" + why + "): it has to be built again")
      if (removed > 0) log.warning("Projection " + spec.name + ": the active build forgot " + removed + " aggregates that the store no longer has (F311)")
      refused.foreach(why => log.warning("Projection " + spec.name + " has versions of aggregates that the store no longer has and cannot clear what " +
        "it derived from them (" + why + "). Those deleted for good while it served unchanged keep their documents until it is built again"))
      catchingUp = None
      reconcile()
      if (catchingUp.isEmpty) {
        catchUpDue = true // a build began meanwhile: still owed unless that build switches in
        runNextJob() // F388: those that waited for its end
      }
    case BuildCaughtUp if catchingUp.contains(sender()) =>
      // Reconciliation can restore surviving aggregates but cannot see a permanently deleted one.
      // Keep the durable obligation and purge guard without continuously occupying a repair slot.
      catchUpDue = refusedSweep.isDefined
      catchUpRests = catchUpDue
      if (!catchUpDue) log.info("Projection " + spec.name + ": the active build caught up with what it missed while the abandoned build was built")
      catchingUp = None
      catchUpFailure = None
      saveJobs()
      runNextJob() // F367: those that waited for its end
    case CatchUp =>
      catchUpRests = false
      catchUp()
    case ReadJobs => readJobs()
    case BuildCaughtUp if targeted.exists(_.builder.contains(sender())) => targetRebuilt()
    // F368: of the build's own builder only. One that was stopped or replaced says nothing about the build in progress, which
    // would switch in unfinished on its word.
    case BuildCaughtUp if !builder.contains(sender()) => ()
    case BuildCaughtUp =>
      caughtUp = true
      recordsRead = reports.get(sender()).fold(0L)(_.aggregatesTotal)
      logged("could not save how long its build took")(positions.foreach(_.save(BuildPosition(bulkDone = true, 0L))))
      releaseSlot()
      runNextJob() // the build's own targeted rebuilds, before it switches in
      trySwitch()
    case RebuildAggregates(target) => rebuildTarget(target, sender())
    // R17: a purge waits for builds; its other messages go to the active build.
    case check: PurgeCheck => (building, targeted.map(_.job).orElse(jobs.headOption), active) match {
      case (Some(b), _, _) => sender() ! PurgeCheckAnswer(spec.name, Some("build " + b.record.number + " of projection " + spec.name + " is in progress"))
      // F313: a catch-up reads aggregates that the purge deletes; what it read before could be written after.
      case _ if refusedSweep.isDefined =>
        sender() ! PurgeCheckAnswer(spec.name, Some("projection " + spec.name + " has to be built again: it could not clear what was deleted for good"))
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
    case ResetForRebuildDone(aggregates) => if (resetAnswered) {
      targeted = targeted.map(t => t.copy(job = t.job.copy(failed = None), aggregates = aggregates, resetFailed = None))
      if (targeted.exists(t => clearsOnly(t.job))) targetRebuilt("cleared (the new build has it rebuilt)") else startTargetedBuilder()
    }
    case RetryTargeted => targeted.filter(_.retry.contains(Resting)).foreach { t =>
      // F390: one that cannot be cleared lets the others past it, one after each time it failed.
      if (t.resetFailed.isDefined && jobs.exists(canRun)) {
        targeted = None
        jobs :+= t.job.copy(failed = t.resetFailed)
        runNextJob()
      } else {
        targeted = Some(t.copy(retry = Some(AwaitsTurn)))
        retryTargeted()
      }
    }
    case Status.Failure(e) if resetAnswered => resetFailed(targeted.get, e)
    case CheckSwitch => trySwitch()
    case status: ProjectionStatus if building.exists(_.ref == sender()) =>
      if (buildJobsWaiting) trySwitch() // the last of them tries again
      else if (status.failures.isEmpty && status.retrying.isEmpty) switchNow() else {
        // `failures` holds the first 100 only, and an aggregate retried now may be among them: the total counts each once.
        val gaveUp = math.max(status.failuresTotal, status.failures.size)
        val retried = status.retrying.count(id => !status.failures.exists(_.aggregateId == id))
        val failed = gaveUp + retried
        failedRecords = Some(BuildWait.FailedRecords(gaveUp, retried, status.databaseFailure))
        if (failed != failedLogged) {
          failedLogged = failed
          log.warning("Projection " + spec.name + ": build " + building.get.record.number + " caught up with " + failed +
            " failed subscriptions; it replaces the active build once they are retried or skipped (ToBuildInProgress)")
        }
        checkSwitchIn(30.seconds)
      }
    case HandedOver => handedOver(sender())
    case RemoveNow(old) => removeNow(old)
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
    case BuildRecordSkipped => runningBuild.filter(_.ref == sender()).foreach(b => logged("could not count a record skipped")(registry.countSkipped(spec.name, b.record.number)))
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
    case GetBuilds =>
      noteWait()
      sender() ! Builds(spec.name, active.map(_.record), building.map(b => saved(b.record)), caughtUp, heldBy.filter(_ => building.isDefined),
        waits.map(_._1), waits.map(_._2), activeWork, undropped.toSeq.sortBy(_._1).map(_._2) ++ orphansLeft)
    case Retirement.Dropped(build) =>
      dropped(build)
      retirement ! Retirement.DropOrphans
    case Retirement.CouldNotDrop(what) => what.build.foreach(build => undropped += build -> what)
    case Retirement.OrphansLeft(left) => orphansLeft = left
    // F152: the running builder answers, a full build's or a targeted rebuild's.
    case BuildStatusReport(status) => reports += sender() -> status
    // CR-7: answered at once, from what the builder reported last, never waiting on its reads.
    case GetBuildStatus => builder.orElse(targeted.flatMap(_.builder)) match {
      case Some(b) => sender() ! reports.getOrElse(b, BuildStatus("Starting", saved(building.getOrElse(active.get).record).position.position, 0, 0, 0, 0))
      case None => sender() ! building.fold(BuildStatus.NoBuild)(b =>
        inTroubleNow(BuildStatus.waiting(saved(b.record).position.position, heldBy)))
    }
    case request: RequestRepublish => builder.foreach(_.forward(request)) // from the build in progress, before its builder runs
    case Terminated(ref) => terminated(ref)
    case message => serving.foreach { instance =>
      message match {
        case trace: io.reactivecqrs.core.projection.LocalQueryTrace => trace.forwardedAt = System.nanoTime()
        case _ =>
      }
      instance.ref.forward(message)
    }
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
      missingContexts = missing
      releaseSlot()
    } else {
      val kept = new RegistryBuildPositions(registry, spec.name, b.record.number)
      positions = Some(kept)
      troubleOver() // a builder runs again: it says itself whether it moves
      nothingWaited()
      logged("could not record which aggregate types its build receives")(saveTypes(b.record))
      builder = Some(context.watch(context.actorOf(Props(new ProjectionBuilder(b.ref, b.record.subscriber, BuildPlan(listeners), settings.eventStore,
        settings.subscriptionsState, runtime.sources, kept, self, settings.builder, restoreFailures = Some(failuresOf(b.record)), reportStatus = true))
        .withDispatcher(BlockingDispatcher.builds),
        childName("builder", b.record.number))))
    }
  }

  // A build with failed subscriptions does not replace the active one until they are repaired, nor one with targeted
  // rebuilds still to do (F192).
  private def trySwitch(): Unit = if (caughtUp && !buildJobsWaiting && unconfirmed.isEmpty) building.foreach(_.ref ! GetProjectionStatus)

  private def checkSwitchIn(wait: FiniteDuration): Unit = {
    switchCheck.foreach(_.cancel())
    switchCheck = Some(context.system.scheduler.scheduleOnce(wait, self, CheckSwitch)(context.dispatcher))
  }

  private def releaseSlot(): Unit = {
    slotAsked = false
    runtime.slots ! ReleaseBuildSlot
  }

  private def buildJobsWaiting: Boolean = (targeted.map(_.job) ++ jobs).exists(_.build.isDefined)

  // F235: a switch that committed although its caller saw a failure is found done when it is tried again.
  private def switchNow(): Unit = building.foreach { b =>
    val switched = try Some(registry.switch(spec.name, b.record.number) ||
      registry.projection(spec.name).flatMap(_.active).exists(_.number == b.record.number)) catch {
      case NonFatal(e) =>
        log.error(e, "Projection " + spec.name + " could not switch to build " + b.record.number + "; it tries again in " + settings.restartAfter)
        inTrouble("the registry could not switch to it (" + Errors.describe(e) + "); it tries again in " + settings.restartAfter, Some(e))
        checkSwitchIn(settings.restartAfter)
        None
    }
    if (switched.contains(true)) {
      log.info("Projection " + spec.name + " switched to build " + b.record.number + " (version " + b.record.version + ")")
      val old = active.filterNot(_.record.number == b.record.number)
      // F406: before it serves, so nothing is pushed for the old one's subscribers ahead of what the old one still has.
      old.foreach(o => b.ref ! Replaces(o.ref, settings.handoverWithin))
      b.ref ! Activate
      logged("could not record its build's history")(registry.finished(spec.name, b.record.number, old.map(_.record.version), recordsRead))
      active = Some(b)
      building = None
      caughtUp = false
      builder = None
      troubleOver()
      nothingWaited()
      // C4: the build that owed a catch-up is replaced by one built from the store.
      refusedSweep = None
      catchUpRests = false
      if (catchUpDue || catchingUp.isDefined) {
        catchingUp.foreach(context.stop)
        catchingUp = None
        catchUpDue = false
        catchUpFailure = None
      }
      if (old.isDefined) jobsAfterSwitch() // a first build's instance goes on with its own
      old.foreach { o =>
        retiring += o.ref -> o.record
        retiredAt += o.record.number -> Instant.now
        o.ref ! ReplacedBy(b.ref)
        if (o.subscribed && buses.nonEmpty) {
          removing += o.ref -> buses.keySet
          removeNowIn(settings.handoverWithin, o.ref)
        } else o.ref ! Retire(active.map(_.ref))
      }
    } else if (switched.contains(false)) {
      log.error("Projection " + spec.name + ": build " + b.record.number + " is no longer the build in progress in the registry; it does not switch. " +
        "Another process changed the registry (a second application on this database?); the projection reads it again when it starts again")
      troubleOver()
      registryChanged = true
    }
  }

  // F388, F389: what was to be rebuilt in the build replaced. The new one read it from the store after it was asked for, or
  // had it rebuilt before the switch (`buildJobsWaiting`): it is done again only for those who wait for the answer.
  private def jobsAfterSwitch(): Unit = {
    val replaced = targeted.filter(_.job.build.isEmpty)
    replaced.flatMap(_.builder).foreach(context.stop)
    if (replaced.isDefined) targeted = None
    jobs = (replaced.map(_.job) ++ jobs).filter(j => j.build.isDefined || j.requesters.nonEmpty).toVector
    saveJobs()
    runNextJob()
  }

  // F406: only now that its successor has its push subscriptions: what a bus sends the successor alone finds them there.
  private def handedOver(old: ActorRef): Unit = removing.get(old).foreach(_.foreach(_ ! RemoveOnceAnswered(old)))

  // F406: it did not finish in time, stopped, or a bus did not answer: the buses that have it let it go at once, and are
  // asked again until they answer.
  private def removeNow(old: ActorRef): Unit = removing.get(old).foreach { waiting =>
    log.warning("Projection " + spec.name + ": the replaced build " + retiring.get(old).fold("stopped")(b => s"${b.number} did not finish in ${settings.handoverWithin}") +
      "; it is taken off the event bus of " + waiting.map(_.path.address).mkString(", ") + " at once, and its push subscribers are told to subscribe again, as they may miss an update")
    // F407: ahead of the buses, which drop what they still had for the old one: its successor's own limit may end later.
    (active.map(_.ref) ++ retiring.keys).foreach(_ ! HandoverEnds(old))
    waiting.foreach(_ ! RemoveSubscriber(old))
    removeNowIn(settings.restartAfter, old)
  }

  private def removeNowIn(wait: FiniteDuration, old: ActorRef): Unit =
    context.system.scheduler.scheduleOnce(wait, self, RemoveNow(old))(context.dispatcher)

  // No bus waits for the old instance any more: it stops.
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
  // that does not serve yet does it before it does. F367: a first build, which serves while it is built, does it at once
  // and again once it caught up: its builder may have read the target before it changed, and apply that after it was cleared.
  private def rebuildTarget(target: RebuildTarget, requester: ActorRef): Unit = {
    val types = typesOf(target)
    if (types.isEmpty || serving.isEmpty) requester ! RebuildRefused(s"$target is not of an aggregate type the projection receives")
    else if (target.isInstanceOf[RebuildTarget.OneSpace] &&
      settings.eventStore.aggregatesOf(types, AggregateId(Long.MinValue), 1, AggregateScope.InSpace(SpaceId(-1))).nonEmpty)
      requester ! RebuildRefused("aggregates of " + types.map(_.simpleName).mkString(", ") + " have no space yet: run backfillSpaces first (F49)")
    else {
      if (active.isDefined) addJob(Job(target, None, Vector(requester)))
      building.foreach(b => addJob(Job(target, Some(b.record.number), if (active.isDefined) Vector.empty else Vector(requester))))
      saveJobs()
      runNextJob()
    }
  }

  // A first build: one instance serves and is built.
  private def servesWhileBuilt: Boolean = building.exists(b => active.exists(_.ref == b.ref))

  // A job like one waiting (not running) is that one, with one more requester.
  private def addJob(job: Job): Unit = jobs.indexWhere(j => j.target == job.target && j.build == job.build) match {
    case -1 => jobs :+= job
    case i => jobs = jobs.updated(i, jobs(i).copy(requesters = jobs(i).requesters ++ job.requesters))
  }

  private def instanceOfJob(job: Job): Option[Instance] = job.build match {
    case None => active
    case Some(n) => building.filter(_.record.number == n)
  }

  // The next job that can run: the active build's at once, unless it catches up, whose reconciliation may have read the
  // target before it changed (F367); a build's once it caught up. A build's whose build is gone is dropped: a later build
  // reads the store as it is now.
  private def runNextJob(): Unit = if (targeted.isEmpty) {
    jobs = jobs.filter(j => instanceOfJob(j).isDefined || { j.requesters.foreach(_ ! RebuildRefused("the build it was for ended")); false })
    val runnable = jobs.filter(canRun)
    runnable.find(!isWide(_)).orElse(runnable.headOption.filter(_ => hasTurn)).foreach { job =>
      jobs = jobs.filterNot(_ eq job)
      startJob(job)
    }
  }

  private def canRun(job: Job): Boolean = job.build.fold(catchingUp.isEmpty)(n => caughtUp && building.exists(_.record.number == n))

  // B4: a job that reads many aggregates waits for its turn among the projections; the rebuild of one never does.
  private def isWide(job: Job): Boolean = !job.target.isInstanceOf[RebuildTarget.OneAggregate]

  // F373: work that failed gives its turn to other projections while it waits to be tried again.
  // F392: a catch-up that runs keeps its turn when a build starts beside it.
  private def needsTurn: Boolean = active.isDefined && (
    targeted.fold(jobs.filter(canRun).exists(isWide))(t => isWide(t.job) && !t.retry.contains(Resting)) ||
      catchingUp.isDefined || building.isEmpty && catchUpDue && !catchUpRests)

  // Whether wide work may start now; asks for the turn when there is none. The smaller work is granted first: an
  // organization, then a catch-up, which reads what changed, then a type.
  private def hasTurn: Boolean = {
    if (!turnHeld && !turnAsked) {
      turnAsked = true
      runtime.repairs ! RequestBuildSlot((targeted.map(_.job) ++ jobs.filter(canRun)).collectFirst { case Job(_: RebuildTarget.OneSpace, _, _, _) => 2 }
        .getOrElse(if (catchUpDue) 1 else 0))
    }
    turnHeld
  }

  private def giveTurnBack(): Unit = {
    turnHeld = false
    turnAsked = false
    runtime.repairs ! ReleaseBuildSlot
  }

  private def startJob(job: Job): Unit = instanceOfJob(job).foreach { instance =>
    targeted = Some(Targeted(job, instance.ref, typesOf(job.target), 0, None, resetFailed = job.failed))
    log.info("Projection " + spec.name + " rebuilds " + job.target + job.build.fold("")(n => " in build " + n))
    // F281: a first build's instance serves and is built: told to serve unchanged, it would take no event any more.
    if (clearsOnly(job)) instance.ref ! ServeUnchanged
    reset(job)
  }

  // An active build that serves its tables unchanged while another is built only clears the target: the code may not fit
  // its documents (ServeStale), and the new build has the target rebuilt before it switches in.
  private def clearsOnly(job: Job): Boolean =
    job.build.isEmpty && building.isDefined && !servesWhileBuilt && spec.whileBuilding == ServeStale

  // Whether the message is the answer of the instance that was told to clear the target.
  private def resetAnswered: Boolean = targeted.exists(t => t.builder.isEmpty && t.on == sender())

  // F283, F373: what failed is tried again once it waited and has its turn.
  private def retryTargeted(): Unit = targeted.filter(t => t.retry.contains(AwaitsTurn) && (!isWide(t.job) || hasTurn)).foreach { t =>
    targeted = Some(t.copy(retry = None))
    if (t.resetFailed.isDefined) reset(t.job) else startTargetedBuilder()
  }

  private def retryLater(t: Targeted): Unit = {
    targeted = Some(t.copy(retry = Some(Resting)))
    context.system.scheduler.scheduleOnce(settings.restartAfter, self, RetryTargeted)(context.dispatcher)
  }

  private def reset(job: Job): Unit = instanceOfJob(job).foreach { instance =>
    targeted = targeted.map(_.copy(on = instance.ref))
    val (eventStore, scope, types) = (settings.eventStore, scopeOf(job.target), typesOf(job.target))
    // F112: listed by the projection when it resets, after the deliveries it took before.
    instance.ref ! ResetForRebuild(job.target, () => Iterator.unfold(AggregateId(Long.MinValue)) { after =>
      val page = eventStore.aggregatesOf(types, after, 1000, scope)
      page.lastOption.map(last => (page.map(_.aggregateId), last.aggregateId))
    }.flatten.toVector)
  }

  // F283: a reset that failed changed nothing, so the target keeps what it had: for an erasure, the erased values. The job
  // of a build in progress has no one waiting who could ask again, so it is tried again until it succeeds, and the build
  // does not switch in before (`buildJobsWaiting`). The active build's is tried again while the database is what failed;
  // on another failure its requester is told, who can ask again or have the projection built again. F371: one that a stop
  // interrupted has no requester left to tell, so it is tried again too. F390: meanwhile others are done, one at a time, and
  // the projection may be built again, which does away with it. A projection that does not clear for targeted rebuilds
  // refuses them.
  private def resetFailed(t: Targeted, e: Throwable): Unit = {
    val unsupported = e.isInstanceOf[UnsupportedOperationException]
    if (!unsupported && (t.job.build.isDefined || t.job.requesters.isEmpty || Errors.transient(e))) {
      val why = Errors.describe(e)
      if (!t.resetFailed.contains(why)) log.error("Projection " + spec.name + " could not clear " + t.target + t.job.build.fold("")(n => " in build " + n) +
        " for its rebuild: " + why + "; it tries again every " + settings.restartAfter +
        (if (t.job.build.isDefined) ", and the build does not replace the active one before"
         else if (Errors.transient(e)) "" else ". If it goes on, have the projection built again (RebuildProjection)"))
      retryLater(t.copy(resetFailed = Some(why)))
    } else {
      if (unsupported) log.info("Projection " + spec.name + " does not rebuild " + t.target + ": " + Errors.message(e))
      else log.error("Projection " + spec.name + " cannot rebuild " + t.target + ": " + Errors.describe(e))
      targeted = None
      saveJobs() // before the answer: the registry says what is left once the requester hears
      t.job.requesters.foreach(_ ! RebuildRefused(Errors.message(e)))
      runNextJob()
      trySwitch()
    }
  }

  // The jobs, the running one first, as lines: "aggregate:12", or "build 3 aggregate:12" for a build's.
  private def saveJobs(): Unit = if (jobsRead) logged("could not save its targeted rebuilds in the registry; one a stop interrupts is lost") {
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
  private def catchUp(): Unit = if (catchUpDue && !catchUpRests && building.isEmpty && catchingUp.isEmpty && active.isDefined && hasTurn) active.foreach { a =>
    catchUpDue = false
    log.warning("Projection " + spec.name + ": the active build served unchanged while an abandoned build was built; it catches up")
    catchingUp = Some(context.watch(context.actorOf(Props(new DeletedSweep(a.ref, a.record.subscriber, settings.eventStore, settings.subscriptionsState,
      self)).withDispatcher(BlockingDispatcher.builds), childName("catch-up-deleted", a.record.number))))
  }

  private def reconcile(): Unit = if (building.isEmpty) active.foreach { a =>
    catchingUp = Some(context.watch(context.actorOf(Props(new ProjectionBuilder(a.ref, a.record.subscriber, BuildPlan(listeners), settings.eventStore,
      settings.subscriptionsState, runtime.sources, ReconcileOnly, self, settings.builder, Some(AggregateScope.All), Some(failuresOf(a.record)))).withDispatcher(BlockingDispatcher.builds),
      childName("catch-up", a.record.number))))
  }

  private def startTargetedBuilder(): Unit = for (t <- targeted; instance <- instanceOfJob(t.job)) {
    val plan = BuildPlan(listeners.filter { case (aggregateType, _) => t.types.contains(aggregateType) })
    val builder = context.watch(context.actorOf(Props(new ProjectionBuilder(instance.ref, instance.record.subscriber, plan, settings.eventStore,
      settings.subscriptionsState, runtime.sources, NoPositions, self, settings.builder, Some(scopeOf(t.target)), Some(failuresOf(instance.record)),
      reportStatus = true)).withDispatcher(BlockingDispatcher.builds)))
    targeted = Some(t.copy(builder = Some(builder)))
  }

  // A job left in the registry runs again at the next start, which repeats a finished rebuild harmlessly.
  private def targetRebuilt(how: String = "rebuilt"): Unit = targeted.foreach { t =>
    log.info("Projection " + spec.name + " " + how + " " + t.target + t.job.build.fold("")(n => " in build " + n))
    targeted = None
    saveJobs()
    t.job.requesters.foreach(_ ! AggregatesRebuilt(t.target, t.aggregates))
    runNextJob()
    trySwitch()
  }

  private def logged(what: String)(work: => Unit): Unit = try work catch {
    case NonFatal(e) => log.error(e, "Projection " + spec.name + " " + what)
  }

  // F390: a rebuild of a part that keeps failing does not stand in the way of a new build, which does without it.
  private def rebuild(): Unit = (building, (targeted.filter(_.resetFailed.isEmpty).map(_.job) ++ jobs.filter(_.failed.isEmpty)).headOption) match {
    case (Some(b), _) => sender() ! RebuildRefused("build " + b.record.number + " is in progress")
    case (_, Some(j)) => sender() ! RebuildRefused("the rebuild of " + j.target + " is in progress")
    case _ =>
      val b = instanceOf(startBuild())
      caughtUp = false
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
      case Some(retired) =>
        drop(retired)
        removeNow(ref) // where it stopped by itself, before the buses let it go
      case None if catchingUp.contains(ref) =>
        log.warning("Projection " + spec.name + ": the active build's catch-up stopped" + causeOf(ref) + "; it runs again in " + settings.restartAfter)
        catchingUp = None
        catchUpDue = true
        catchUpRests = true
        catchUpFailure = Some("it stopped" + causeOf(ref))
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, CatchUp)(context.dispatcher)
        runNextJob()
      case None if targeted.exists(_.builder.contains(ref)) =>
        log.warning("Projection " + spec.name + ": the rebuild of " + targeted.get.target + " stopped" + causeOf(ref) + "; it runs again in " + settings.restartAfter)
        targeted.foreach(t => retryLater(t.copy(builder = None, failure = Some("it stopped" + causeOf(ref)))))
      case None if builder.contains(ref) =>
        builder = None
        if (!caughtUp) {
          log.warning("Projection " + spec.name + ": the builder of build " + building.map(_.record.number).getOrElse("-") + " stopped" + causeOf(ref) +
            "; it continues in " + settings.restartAfter)
          troubled("the builder", ref)
          releaseSlot()
          context.system.scheduler.scheduleOnce(settings.restartAfter, self, AskForSlot)(context.dispatcher)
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
        // Its targeted rebuild runs again once the new instance caught up; not before, on the stopped one (F369).
        caughtUp = false
        buildStopped = true
        targeted.filter(_.job.build.contains(building.get.record.number)).foreach { t =>
          t.builder.foreach(context.stop)
          jobs = t.job +: jobs
          targeted = None
          runNextJob()
        }
        releaseSlot()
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
        // The jobs run again at the start, those the registry could not be given too (F393); their requesters are answered now.
        val left = targeted.map(_.job).toVector ++ jobs
        left.foreach(j => j.requesters.foreach(_ ! RebuildRefused("the projection restarts; the rebuild of " + j.target + " runs again then")))
        targeted = None
        jobs = left.map(_.copy(requesters = Vector.empty))
        jobsRead = false
        // F369: the catch-up asks the stopped instance and would wait for ever; the registry has it as owed.
        catchingUp.foreach(context.stop)
        catchingUp = None
        catchUpRests = false
        releaseSlot()
        active = None
        building = None
        builder = None
        caughtUp = false
        buildStopped = false
        unconfirmed = Map.empty
        whenCovered = Vector.empty
        nothingWaited()
        context.become(guarded(starting))
        context.system.scheduler.scheduleOnce(settings.restartAfter, self, Start)(context.dispatcher)
      case None => ()
    }
  }

  // B5: a retired build's tables, subscription versions and failures go in the background.
  private def drop(retired: BuildRecord): Unit = if (!dropping.contains(retired.number)) {
    dropping += retired.number
    retirement ! Retirement.DropBuild(retired, retiredAt.getOrElse(retired.number, Instant.now))
    retiredAt -= retired.number
  }

  private def dropped(build: Int): Unit = {
    dropping -= build
    undropped -= build
  }

  private def describe: String =
    "serves build " + active.map(a => s"${a.record.number} (version ${a.record.version})").getOrElse("-") +
      building.map(b => s", builds ${b.record.number} (version ${b.record.version})").getOrElse("")
}
