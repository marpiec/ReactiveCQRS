package io.reactivecqrs.core.projection

import java.time.Instant
import java.util.concurrent.{ExecutorService, Executors, TimeUnit}

import org.apache.pekko.actor.{Actor, ActorRef, Cancellable, Status}
import io.reactivecqrs.api.id.{AggregateId, SpaceId}
import io.reactivecqrs.api._
import io.reactivecqrs.core.delivery.{CannotRestore, DeliveryContent, DeliveryContents, NothingToRepublish, SequenceGate}
import io.reactivecqrs.core.delivery.SequenceGate.{AlreadyApplied, Apply, Gap}
import io.reactivecqrs.core.eventbus.EventsBusActor._
import io.reactivecqrs.core.metrics.{Metrics, ReactiveMetrics}
import io.reactivecqrs.core.util.{Backoff, BlockingDispatcher, DatabaseFailure, MyActorLogging}
import org.slf4j.Logger
import scalikejdbc.DBSession

import scala.collection.mutable
import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.reflect.ClassTag
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}
import io.reactivecqrs.core.util.Errors

/** A query parked until the read model can answer it (`delayIfNotAvailable`), or until `until`. */
sealed trait DelayedQuery {
  /** When it is answered with what there is. */
  val until: Instant
  /** Who gets the answer. */
  val respondTo: ActorRef
}
private case class SyncDelayedQuery(until: Instant, respondTo: ActorRef, search: () => Option[Any]) extends DelayedQuery
/** `searchedAt`: the count of applied updates when its search began (F163). */
private case class AsyncDelayedQuery(until: Instant, respondTo: ActorRef, search: () => Future[Option[Any]], searchedAt: Long) extends DelayedQuery
private case class AsyncDelayedQueryCustom[T](until: Instant, respondTo: ActorRef, search: () => Future[T], found: T => Boolean, searchedAt: Long) extends DelayedQuery

/** The aggregate types and listener kinds of a projection, one per listener: what a build delivers (D58). */
case object GetListeners
/** The answer to `GetListeners`. */
case class Listeners(subscriptions: Seq[(AggregateType, SubscriptionType)])

// D20a: a projection's failed subscriptions, and what an operator can do about them.

/** Asks a projection for its `ProjectionStatus`. */
case object GetProjectionStatus
/** `retrying`: aggregates whose listener failed and is retried now; `waitingForGap`: aggregates waiting for missing
  * versions to be re-published. An answer stays small enough for another node (F228): `failures` holds the first 100,
  * oldest first, each error cut to 500 characters, and `failuresTotal` counts them all; the lists of aggregates hold at
  * most 1 000 each. `waitingForDatabase`: aggregates whose deliveries the database refused for a reason of its own
  * (F301), tried again until `ProjectionActorOptions.databaseGiveUpAfter`; `databaseFailure` says why. */
case class ProjectionStatus(projectionName: String, failures: Seq[SubscriptionFailure], retrying: Seq[AggregateId], waitingForGap: Seq[AggregateId],
                            failuresTotal: Int = 0, waitingForDatabase: Seq[AggregateId] = Nil, databaseFailure: Option[DatabaseWait] = None)
/** Why a projection waits for the database: the `kind` and `text` of the latest `DatabaseFailure` (`OTHER` for one that
  * has none), what the database said (`error`), since when it refuses the aggregate waiting longest, and how many wait. */
case class DatabaseWait(kind: String, text: String, error: String, since: Instant, aggregates: Int)
// D57, D70: a managed projection runs one instance per build, under its supervisor.

/** From the supervisor, before anything else: the name the instance's subscriptions are stored under (its build's). */
case class BindSubscriber(subscriber: String)
/** From the supervisor, which subscribed the instance to `bus` (D15): missing versions are asked from it, and the
  * failures recorded before are retried, as at a start (D20a). */
case class ConnectedTo(bus: ActorRef)
/** The built instance serves from now on: `rebuilding` ends and `onActivated()` runs. */
case object Activate
// F406: at a switch both instances run for a moment. The one replaced hands its push subscriptions over at once and goes on
// pushing for them what it still gets, until no bus sends it anything and it stops (`Retire`); what the new one has for
// them meanwhile it pushes after that. So no update is lost, the newest comes last, and some may come twice. One that does
// not finish in time is cut off, and its subscribers are told to subscribe again (F407).

/** To the instance that starts to serve, before `Activate`: `predecessor` still pushes for the subscriptions it hands
  * over, at most `within`; then the new one pushes for them, whatever the predecessor does. */
case class Replaces(predecessor: ActorRef, within: FiniteDuration)
/** To the instances that serve or are replaced: `predecessor`'s time is over, and the buses drop what they had for it: the one
  * that replaces it waits for it no longer (F407). */
case class HandoverEnds(predecessor: ActorRef)
/** To the instance replaced: `successor` serves from now on; answered `HandedOver` once it has the push subscriptions. */
case class ReplacedBy(successor: ActorRef)
/** The answer to `ReplacedBy`. */
case object HandedOver
/** The instance's build is retired (D57): its push subscriptions go to `successor`, its parked queries are answered with
  * `None`, and it stops. */
case class Retire(successor: Option[ActorRef])
/** The instance serves its tables unchanged while a new build replaces it (`ServeStale` for a build begun at run time,
  * F153): it was removed from the buses, answers the deliveries still on their way without applying them, and asks for
  * no missing versions, until a `ConnectedTo` connects it again. */
case object ServeUnchanged

/** What a targeted rebuild covers (D63, R14): one aggregate, one aggregate type, or one organization's aggregates. */
sealed trait RebuildTarget
object RebuildTarget {
  /** One aggregate. */
  case class OneAggregate(aggregateId: AggregateId) extends RebuildTarget
  /** Every aggregate of a type. */
  case class OneType(aggregateType: AggregateType) extends RebuildTarget
  /** Every aggregate of an organization. */
  case class OneSpace(spaceId: SpaceId) extends RebuildTarget
}
/** From the supervisor, before a targeted rebuild: the projection lists the target's aggregates (`aggregatesOf`) once it
  * applied every delivery taken before, so an aggregate made meanwhile is either listed or delivered after the reset
  * (F112); then, in one transaction, it clears what it derived from the target (`clearForRebuild`) and forgets its
  * versions of those aggregates (and their failures), so the builder's deliveries apply anew. Answered with
  * `ResetForRebuildDone` and how many aggregates it reset, or `Status.Failure` when the projection does not implement
  * `clearForRebuild`. */
case class ResetForRebuild(target: RebuildTarget, aggregatesOf: () => Seq[AggregateId])
/** The answer to `ResetForRebuild`: how many aggregates were reset. */
case class ResetForRebuildDone(aggregates: Int)

// R17: the purge of an organization.

/** From a purge, before it deletes anything: answered `PurgeCheckAnswer`, with the reason when the projection cannot take
  * part: it does not implement `clearForRebuild`, or (a managed one) a build or a targeted rebuild runs. */
case class PurgeCheck(space: SpaceId)
/** The answer to `PurgeCheck`: `None` when the projection can take part in the purge. */
case class PurgeCheckAnswer(projectionName: String, refusal: Option[String])
/** From a purge, after it deleted these aggregates of the space: the projection forgets them (versions, queues, failures)
  * and, for `ProjectionActorOptions.purgedDropWindow`, acknowledges deliveries of them without applying them, as one may
  * still be on its way. Answered `PurgedAggregatesForgotten`. */
case class PurgedAggregates(space: SpaceId, aggregateIds: Seq[AggregateId])
/** The answer to `PurgedAggregates`: how many aggregates the projection forgot. */
case class PurgedAggregatesForgotten(projectionName: String, count: Int)
/** From a purge, last: the projection clears what it derived from the space (`clearForRebuild(OneSpace(space))`) in one
  * transaction. Answered `SpacePurged`, or `Status.Failure`. */
case class PurgeSpace(space: SpaceId)
/** The answer to `PurgeSpace`. */
case class SpacePurged(projectionName: String, space: SpaceId)

// D57, D58, D61: a projection being built is fed by a builder that reads the event store.

/** The projection is being built from the store by `builder` (D57): until `GoLive`, deliveries from the bus are
  * acknowledged without being applied, as the builder reads their events from the store, and missing versions are
  * asked from the builder. */
case class BuildFromStore(builder: ActorRef)
/** Deliveries from the bus are applied again; the failures recorded meanwhile are retried. Answered with
  * `ProjectionLive`. */
case object GoLive
/** The answer to `GoLive`. */
case object ProjectionLive

/** From a builder (D58, D61): versions of many aggregates, each whole (D96), applied in one transaction. Answered with
  * `ChunkApplied`. */
case class ApplyChunk(id: Long, items: Seq[ChunkItem])
/** One subscription's versions `first` to `last` of one aggregate: its events (none for a state listener) and the
  * aggregate's state after `last` (for a part of a longer range read by version, after the range, as an owner's
  * re-published parts carry). `startsSequence`: nothing before `first` is needed: it is the aggregate's squash event
  * (F98), or the item holds the aggregate's whole state (D62). `unreadable`: the event at `first` cannot be read from
  * the store, so the subscription fails there (D20a) instead of stopping the build (F82). `bytes`: its events' stored
  * sizes and about its state's, which bound a chunk (F126, B1); 0 when not known. */
case class ChunkItem(subscriptionType: SubscriptionType, aggregateType: AggregateType, aggregateId: AggregateId,
                     first: AggregateVersion, last: AggregateVersion, events: Seq[EventInfo[Any]], aggregateRoot: Option[Any],
                     startsSequence: Boolean = false, unreadable: Option[String] = None, bytes: Long = 0)
/** `gaps`: subscriptions whose items were not applied because versions before them are missing, with the first missing
  * one. `handedOver`: items applied one aggregate at a time instead, like deliveries (the chunk failed, or the
  * subscription had deliveries at work); each is answered to the builder with `MessageAck` or `MessageFailed`. Items
  * of an aggregate whose subscription is failed are left out (D20a): a retry repairs it. */
case class ChunkApplied(id: Long, gaps: Seq[ChunkGap], handedOver: Int)
/** A subscription whose chunk items wait for versions from `from` on. */
case class ChunkGap(subscriptionType: SubscriptionType, aggregateType: AggregateType, aggregateId: AggregateId, from: AggregateVersion)

/** Has the aggregate's failed versions delivered again; each failure is cleared once its version is applied. */
case class RetryFailedSubscription(aggregateId: AggregateId)
/** Retries every failed subscription, a few per second; answered with `FailedSubscriptionsRetried`. */
case object RetryAllFailedSubscriptions
/** The answer to `RetryAllFailedSubscriptions`: how many failed subscriptions are retried. */
case class FailedSubscriptionsRetried(count: Int)
/** Marks each failed version of the aggregate as applied without applying it, and continues from the version after. A
  * "versions from N are missing" failure is not marked (F201: those versions may not exist yet), only asked for again;
  * `pastMissing` marks N too, for versions that exist but cannot arrive, such as an event larger than a message between
  * nodes may be (F304). */
case class SkipFailedVersion(aggregateId: AggregateId, pastMissing: Boolean = false)
/** The answer to both: how many failed subscriptions of the aggregate were retried or skipped. */
case class FailedSubscriptionsHandled(aggregateId: AggregateId, count: Int)

/** CR-4: skips every version of the aggregate, up to its stored version, in one build: to a managed projection's
  * supervisor for its active build, or inside `ToBuildInProgress` for the build in progress, at any phase of it. Every
  * subscription of the build to the aggregate is marked applied up to that version without applying it, its failures
  * cleared, and its record of a failed restore says "skipped" (`restoreFailures`). Answered with `AggregateSkipped`, or
  * `Status.Failure` from a projection that is not managed. */
case class SkipAggregate(aggregateId: AggregateId)
/** The answer to `SkipAggregate`: the subscriptions skipped, up to `upTo` (0 for an aggregate that no longer exists, whose
  * failures are cleared). */
case class AggregateSkipped(aggregateId: AggregateId, upTo: AggregateVersion, subscriptions: Int)
/** From the supervisor, `SkipAggregate` with what the store says of the aggregate: its type and version, if it exists. */
private[core] case class SkipAggregateUpTo(aggregateId: AggregateId, aggregateType: Option[AggregateType], upTo: AggregateVersion)
/** To the supervisor, from an instance of a build: a failure of the aggregate was cleared, so its record of a failed
  * restore in the build goes (CR-4). */
private[core] case class BuildFailureCleared(aggregateId: AggregateId)
/** CR-6: the failures of versions that never arrived. Their error starts with `Prefix` (F201: such versions are not
  * marked applied by a plain skip); one the store lacks names its range, which `SkipFailedVersion(pastMissing = true)`
  * moves past whole. */
private[core] object MissingVersions {
  val Prefix = "versions from "
  def fromStore(start: AggregateVersion, end: AggregateVersion): String = Prefix + start.asInt + " to " + end.asInt + " are missing from the store"
  private val FromStore = """versions from (\d+) to (\d+) are missing from the store""".r.unanchored
  /** The last version a "missing from the store" failure names. */
  def endOf(error: String): Option[AggregateVersion] = error match {
    case FromStore(_, end) => Some(AggregateVersion(end.toInt))
    case _ => None
  }
}

/** To the supervisor, from an instance of a build: the aggregate was skipped (CR-4); None for one that is gone. */
private[core] case class BuildAggregateSkipped(aggregateId: AggregateId, aggregateType: Option[AggregateType])
/** To the supervisor, from an instance of a build: an operator skipped a record of it, or versions of one (O4). */
private[core] case object BuildRecordSkipped


object ProjectionActorOptions {
  /** About two minutes of retries (D20a): 1, 2, 4, 8, 16, 30, 30 and 30 seconds between nine attempts. */
  val defaultRetries: Backoff = Backoff(1.second, 30.seconds, maxAttempts = 9)
  /** No grouping, no parallel processing, no events logger, and the defaults below. */
  val DEFAULT = ProjectionActorOptions(0, 1, Set.empty, 0, None)
}

/**
  * How a projection applies its deliveries.
  *
  * @param groupUpdatesDelayMillis how long a live delivery may wait for the next ones of its aggregate, to be applied
  *                                with them; 0 applies each at once
  * @param minimumDelayVersion the first version of an aggregate that may wait (`groupUpdatesDelayMillis`); earlier ones,
  *                            such as a new aggregate's first event, are applied at once
  * @param eventsToProcessImmediately event classes whose deliveries never wait (`groupUpdatesDelayMillis`); for event
  *                                   listeners and listeners of aggregates with events
  * @param parallelUpdateProcessing how many threads apply deliveries (above 1), on the same projection object: its
  *                                 listeners must then be thread-safe; 0 or 1 applies them on one thread
  * @param eventsLogger a logger that, at debug level, logs every delivery received and every batch applied
  * @param retries how a listener that fails on an aggregate is retried before the failure is recorded (D20a)
  * @param retryFailuresOnStart retry the failures recorded before the start (D20a)
  * @param gapRequestRepeat how long a request for missing versions waits before it is sent again, doubling up to five
  *                         minutes (D20c)
  * @param gapGiveUpAfter how long missing versions are asked for before the gap is recorded as a failure
  * @param failureRetryInterval the pace of retrying many failures (at start, `RetryAllFailedSubscriptions`)
  * @param maxBatchesPerTransaction how many aggregates' batches one transaction applies at most when deliveries arrive
  *                                 faster than they are applied (D61, F93); 1 applies each alone. Not with
  *                                 `parallelUpdateProcessing`.
  * @param purgedDropWindow how long deliveries of the aggregates an organization's purge deleted are acknowledged
  *                         without being applied (R17)
  * @param databaseGiveUpAfter how long an aggregate's deliveries that the database refuses for a reason of its own (no
  *                            connection, a statement timeout, a lock: `DatabaseFailure`) are tried again before that is
  *                            recorded as a failure of the aggregate (F301); `GetProjectionStatus` shows them at once
  */
case class ProjectionActorOptions (groupUpdatesDelayMillis: Long,
                                   minimumDelayVersion: Int,
                                   eventsToProcessImmediately: Set[Class[_]],
                                   parallelUpdateProcessing: Int,
                                   eventsLogger: Option[Logger],
                                   retries: Backoff = ProjectionActorOptions.defaultRetries,
                                   retryFailuresOnStart: Boolean = true,
                                   gapRequestRepeat: FiniteDuration = 10.seconds,
                                   gapGiveUpAfter: FiniteDuration = 10.minutes,
                                   failureRetryInterval: FiniteDuration = 50.millis,
                                   maxBatchesPerTransaction: Int = 100,
                                   purgedDropWindow: FiniteDuration = 30.minutes,
                                   databaseGiveUpAfter: FiniteDuration = 1.hour) {

  /** These options with `groupUpdatesDelayMillis`. */
  def withGroupUpdatesDelayMillis(millis: Long): ProjectionActorOptions = {
    copy(groupUpdatesDelayMillis = millis)
  }

  /** These options with `minimumDelayVersion`. */
  def withMinimumDelayVersion(version: Int): ProjectionActorOptions = {
    copy(minimumDelayVersion = version)
  }

  /** These options with `eventsLogger`. */
  def withEventsLogger(logger: Logger): ProjectionActorOptions = {
    copy(eventsLogger = Some(logger))
  }

  /** These options with `eventsToProcessImmediately`: it works for listeners that receive events, not for listeners of
    * aggregates alone, which do not know the events. */
  def withEventsToProcessImmediately(classes: Class[_]*): ProjectionActorOptions = {
    copy(eventsToProcessImmediately = classes.toSet)
  }

  /** These options with `parallelUpdateProcessing`: zero means no parallelism. Deliveries are applied on several
    * threads, on the same objects, so the listeners must be thread-safe. */
  def withParallelUpdateProcessing(parallel: Int): ProjectionActorOptions = {
    copy(parallelUpdateProcessing = parallel)
  }

  /** These options with `retries`. */
  def withRetries(retries: Backoff): ProjectionActorOptions = copy(retries = retries)

}

object ListenerOptions {
  /** The listener runs in the transaction that records the subscription's new version. */
  val DEFAULT = ListenerOptions(false)
  /** The listener writes nothing to the database: it runs without a transaction (`noDBSession`). */
  val DISABLED_TRANSACTION = ListenerOptions(true)
}
/** How a listener runs. `noTransaction`: it gets no session, runs before its subscription's new version is written,
  * and may so see a batch again if that write fails (at least once). */
case class ListenerOptions(noTransaction: Boolean = false)

/**
  * A subscriber that keeps a read model (D3). Every delivery goes through the sequence gate (D4) on the subscription's
  * stored version, one aggregate at a time per listener kind: duplicates are acknowledged, new versions are applied in
  * one transaction with the new version (with other aggregates' while deliveries keep arriving, D61), and missing
  * versions are asked from the aggregate's owner (D20c). A listener
  * that fails is retried with back-off; then the failure is recorded and deliveries of that aggregate are answered
  * `MessageFailed` until it is retried or skipped (D20a). See docs/design/M2-delivery.md.
  */
abstract class ProjectionActor(options: ProjectionActorOptions = ProjectionActorOptions.DEFAULT) extends Actor with MyActorLogging {

  private val className = this.getClass.getSimpleName
  /** The name its subscription versions and failures are stored under: the class name, unless a build gives another. */
  protected def subscriberName: String = boundSubscriber.getOrElse(this.getClass.getName)
  private var boundSubscriber: Option[String] = None

  /** True while this instance is built from the store and does not serve yet (D57), and while it applies events a
    * builder gives it again (a targeted rebuild, D63; F114): a listener with side effects (a message to another actor, a
    * push update, an email) does nothing then, as the events are history. */
  protected final def rebuilding: Boolean = !activated || applyingHistory.get()
  private var activated = true
  // Set on the thread that runs a listener (the actor's, or the pool's in parallel mode) while it applies history.
  private val applyingHistory = ThreadLocal.withInitial[Boolean](() => false)

  private def asHistory[T](history: Boolean)(work: => T): T = {
    applyingHistory.set(history)
    try work finally applyingHistory.set(false)
  }

  /** Called when a built instance starts to serve; a projection that kept build-time state in memory finishes it here. */
  protected def onActivated(): Unit = ()

  /** Called when the instance's build is retired, before it stops. */
  protected def onRetired(successor: Option[ActorRef]): Unit = ()

  // F406: see `Replaces` and `ReplacedBy`; for a projection that pushes to subscribers.
  private[projection] def onReplacing(predecessor: ActorRef, within: FiniteDuration): Unit = ()
  private[projection] def onReplacedBy(successor: ActorRef): Unit = ()
  private[projection] def onHandoverEnds(predecessor: ActorRef): Unit = ()

  /** Removes, in the given transaction, what the projection derived from the target of a targeted rebuild (D63), whose
    * events it is then given again from their first: a document per aggregate, a space's documents (`clearSpace`).
    * A projection that does not implement it refuses targeted rebuilds. */
  protected def clearForRebuild(target: RebuildTarget)(implicit session: DBSession): Unit =
    throw new UnsupportedOperationException("Projection " + projectionName + " does not implement clearForRebuild, so it cannot rebuild " + target)

  protected val projectionName: String
  protected val subscriptionsState: SubscriptionsState

  protected val listeners:List[Listener[Any]]

  private val executor: Option[ExecutorService] =
    if (options.parallelUpdateProcessing > 1) Some(Executors.newFixedThreadPool(options.parallelUpdateProcessing)) else None
  private val executionContext: Option[ExecutionContext] = executor.map(ExecutionContext.fromExecutor)

  // F27: listener transactions run on this actor's thread (unless in parallel); on the default dispatcher they hold up
  // everything else that runs there.
  if (executor.isEmpty && context.dispatcher == context.system.dispatchers.defaultGlobalDispatcher) {
    log.warning("Projection " + className + " runs its listener transactions on the default dispatcher; create it with " +
      "Props(...).withDispatcher(BlockingDispatcher.projections) (F27)")
  }

  // ************** Measures (M1)

  // How long a message waits before this actor takes it: one of its own, sent again some seconds after it was taken, so
  // at most one waits. A query waits as long, and then for the deliveries grouped before it.
  private case class MailboxProbe(sentAt: Long)
  private var nextProbe = probeLater()

  private def probeLater(): Cancellable = context.system.scheduler.scheduleOnce(5.seconds)(self ! MailboxProbe(System.nanoTime()))(context.dispatcher)

  private val system = context.system // also used on a pool's threads (parallel mode)
  private def metrics: Metrics = ReactiveMetrics(system).metrics
  private lazy val metricTags = Map("projection" -> projectionName)

  override def postStop(): Unit = {
    nextProbe.cancel()
    executor.foreach(_.shutdown())
  }

  protected trait Listener[+AGGREGATE_ROOT]  {
    def aggregateType: AggregateType
  }

  // ListenerParam and listener are separately so covariant type is allowed
  protected class EventsListener[+AGGREGATE_ROOT: ClassTag](callback: (AggregateId, Seq[EventInfo[AGGREGATE_ROOT]]) => DBSession => Unit, val options: ListenerOptions) extends Listener[AGGREGATE_ROOT] {
    def listener = callback.asInstanceOf[(AggregateId, Seq[EventInfo[Any]]) => DBSession => Unit]
    val aggregateType: AggregateType = AggregateType.of[AGGREGATE_ROOT]
  }

  protected object EventsListener {
    def apply[AGGREGATE_ROOT: ClassTag](listener: (AggregateId, Seq[EventInfo[AGGREGATE_ROOT]]) => DBSession => Unit): EventsListener[AGGREGATE_ROOT] =
      new EventsListener[AGGREGATE_ROOT](listener, ListenerOptions.DEFAULT)

    def noDBSession[AGGREGATE_ROOT: ClassTag](listener: (AggregateId, Seq[EventInfo[AGGREGATE_ROOT]]) => Unit): EventsListener[AGGREGATE_ROOT] =
      new EventsListener[AGGREGATE_ROOT](
        (id: AggregateId, events: Seq[EventInfo[AGGREGATE_ROOT]]) => DBSession => listener(id, events),
        ListenerOptions.DISABLED_TRANSACTION)
  }


  // ListenerParam and listener are separately so covariant type is allowed
  protected class AggregateListener[+AGGREGATE_ROOT: ClassTag](callback: (AggregateId, AggregateVersion, Boolean, Option[AGGREGATE_ROOT]) => DBSession => Unit, val options: ListenerOptions) extends Listener[AGGREGATE_ROOT] {
    def listener = callback.asInstanceOf[(AggregateId, AggregateVersion, Boolean, Option[Any]) => DBSession => Unit]
    val aggregateType: AggregateType = AggregateType.of[AGGREGATE_ROOT]
  }

  protected object AggregateListener {
    def apply[AGGREGATE_ROOT: ClassTag](listener: (AggregateId, AggregateVersion, Boolean, Option[AGGREGATE_ROOT]) => DBSession => Unit): AggregateListener[AGGREGATE_ROOT] =
      new AggregateListener[AGGREGATE_ROOT](listener, ListenerOptions.DEFAULT)

    def noDBSession[AGGREGATE_ROOT: ClassTag](listener: (AggregateId, AggregateVersion, Boolean, Option[AGGREGATE_ROOT]) => Unit): AggregateListener[AGGREGATE_ROOT] =
      new AggregateListener[AGGREGATE_ROOT](
        (id: AggregateId, version: AggregateVersion, created: Boolean, root: Option[AGGREGATE_ROOT]) => DBSession => listener(id, version, created, root),
        ListenerOptions.DISABLED_TRANSACTION)
  }


  // ListenerParam and listener are separately so covariant type is allowed
  protected class AggregateWithEventsListener[+AGGREGATE_ROOT: ClassTag](callback: (AggregateId, AggregateVersion, Option[AGGREGATE_ROOT], Seq[EventInfo[AGGREGATE_ROOT]]) => DBSession => Unit, val options: ListenerOptions) extends Listener[AGGREGATE_ROOT] {
    def listener = callback.asInstanceOf[(AggregateId, AggregateVersion, Option[Any], Seq[EventInfo[Any]]) => DBSession => Unit]
    val aggregateType: AggregateType = AggregateType.of[AGGREGATE_ROOT]
  }

  protected object AggregateWithEventsListener {
    def apply[AGGREGATE_ROOT: ClassTag](listener: (AggregateId, AggregateVersion, Option[AGGREGATE_ROOT], Seq[EventInfo[AGGREGATE_ROOT]]) => DBSession => Unit): AggregateWithEventsListener[AGGREGATE_ROOT] =
      new AggregateWithEventsListener[AGGREGATE_ROOT](listener, ListenerOptions.DEFAULT)

    def noDBSession[AGGREGATE_ROOT: ClassTag](listener: (AggregateId, AggregateVersion, Option[AGGREGATE_ROOT], Seq[EventInfo[AGGREGATE_ROOT]]) => Unit): AggregateWithEventsListener[AGGREGATE_ROOT] =
      new AggregateWithEventsListener[AGGREGATE_ROOT](
        (id: AggregateId, version: AggregateVersion, root: Option[AGGREGATE_ROOT], events: Seq[EventInfo[AGGREGATE_ROOT]]) => DBSession => listener(id, version, root, events),
        ListenerOptions.DISABLED_TRANSACTION)
  }

  private object ReplayQueries



  private lazy val eventListenersMap = listenersOfKind[EventsListener[Any]]
  private lazy val aggregateListenersMap = listenersOfKind[AggregateListener[Any]]
  private lazy val aggregateWithEventListenersMap = listenersOfKind[AggregateWithEventsListener[Any]]

  private def listenersOfKind[L <: Listener[Any] : ClassTag]: Map[AggregateType, L] = {
    validateListeners()
    listeners.collect { case l: L => l.aggregateType -> l }.toMap
  }

  // AR7, F80: a message that fails, such as a query, is answered with the failure; a throw would restart the actor
  // and lose the deliveries it holds. The batches grouped while deliveries arrive are applied before any other
  // message, so a query, a reset or a retirement sees every delivery taken before it.
  override def receive: Receive = {
    case message if handlers.isDefinedAt(message) =>
      try {
        if (!takenWhileGrouping(message)) {
          message match {
            case trace: LocalQueryTrace => trace.dequeuedAt = System.nanoTime()
            case _ =>
          }
          flushGroup()
        }
        handlers(message)
      } catch {
        // A targeted rebuild this projection does not support is refused, not failed: its requester hears why (RebuildRefused)
        case e: UnsupportedOperationException if message.isInstanceOf[ResetForRebuild] =>
          log.info("Projection " + projectionName + " does not rebuild that target: " + e.getMessage)
          sender() ! Status.Failure(e)
        case NonFatal(e) =>
          log.error(e, "Projection " + projectionName + " failed on " + message.getClass.getSimpleName)
          sender() ! Status.Failure(e)
      }
  }

  private lazy val handlers: Receive = receiveUpdate orElse measured(receiveQuery)

  // The time a query takes of this actor's; what an asynchronous one does after that is not in it.
  private def measured(queries: Receive): Receive = new Receive {
    override def isDefinedAt(message: Any): Boolean = queries.isDefinedAt(message)
    override def apply(message: Any): Unit = {
      val from = System.nanoTime()
      try queries(message) finally metrics.time("reactivecqrs.projection.query", metricTags, System.nanoTime() - from)
    }
  }

  private def validateListeners() = {
    if (listeners.exists(l => l.aggregateType == AggregateType.of[Any] || l.aggregateType == AggregateType.of[scala.Nothing])) {
      throw new IllegalArgumentException("Listeners cannot have type defined as Nothing, Any or _ but were: " + listeners.map(_.aggregateType.typeName))
    }
    // F164: a second listener of a kind for a type would replace the first in the maps, silently.
    val repeated = listeners.groupBy(l => (kindOf(l), l.aggregateType.typeName)).collect {
      case ((kind, typeName), declared) if declared.size > 1 => s"${declared.size} ${kind}s of $typeName"
    }
    if (repeated.nonEmpty) {
      throw new IllegalArgumentException("Projection " + projectionName + " declares " + repeated.toSeq.sorted.mkString(", ") +
        ", of which only one would be called: give each aggregate type one listener of each kind")
    }
  }

  private def kindOf(listener: Listener[Any]): String = listener match {
    case _: EventsListener[_] => "EventsListener"
    case _: AggregateListener[_] => "AggregateListener"
    case _: AggregateWithEventsListener[_] => "AggregateWithEventsListener"
    case other => other.getClass.getName
  }

  protected def receiveUpdate: Receive = {
    case GetSubscriptionRequests(registered) =>
      eventBus = Some(sender())
      sender() ! SubscriptionRequests(subscriptionRequests, registered)
      loadFailures()
    case GetListeners => sender() ! Listeners(subscriptions)
    case e: IdentifiableEvents[_] =>
      receiveDelivery(Key(SubscriptionType.EVENTS, e.aggregateId), e.aggregateType,
        Pending(e.events.map(_.version), e.events.asInstanceOf[Seq[EventInfo[Any]]], None, sender(), e.startsAtSquash))
    case a: AggregateWithType[_] =>
      receiveDelivery(Key(SubscriptionType.AGGREGATES, a.id), a.aggregateType,
        Pending(a.events, Seq.empty, a.aggregateRoot, sender(), a.startsAtSquash, storedAt = a.oldestAt))
    case ae: AggregateWithTypeAndEvents[_] =>
      receiveDelivery(Key(SubscriptionType.AGGREGATES_WITH_EVENTS, ae.id), ae.aggregateType,
        Pending(ae.events.map(_.version), ae.events.asInstanceOf[Seq[EventInfo[Any]]], ae.aggregateRoot, sender(), ae.startsAtSquash))
    case r: DeliveryByReference =>
      val subscriptionType = r.kind match {
        case EventsDelivery => SubscriptionType.EVENTS
        case AggregatesDelivery => SubscriptionType.AGGREGATES
        case AggregatesWithEventsDelivery => SubscriptionType.AGGREGATES_WITH_EVENTS
      }
      receiveDelivery(Key(subscriptionType, r.aggregateId), r.aggregateType, Pending((r.from.asInt to r.to.asInt).map(AggregateVersion(_)), Seq.empty, None,
        sender(), r.startsAtSquash, storedAt = r.oldestAt, reference = true))
    case read: ContentsRead => contentsRead(read)
    case chunk: ApplyChunk => applyChunk(chunk, sender())
    case BindSubscriber(subscriber) => boundSubscriber = Some(subscriber)
    case ConnectedTo(bus) =>
      eventBus = Some(bus)
      unchanged = false
      loadFailures()
    case ServeUnchanged =>
      unchanged = true
      eventBus = None
      // F201: the failures stay known (they block deletes and squashes, and are in the status); only the queues go.
      forget(queues.keys.map(_.aggregateId).toSet, keepFailures = true)
      failuresToRetry = Vector.empty
    case Activate =>
      if (!activated) {
        activated = true
        onActivated()
      }
    case Replaces(predecessor, within) => onReplacing(predecessor, within)
    case HandoverEnds(predecessor) => onHandoverEnds(predecessor)
    case ReplacedBy(successor) =>
      onReplacedBy(successor)
      sender() ! HandedOver
    case ResetForRebuild(target, aggregatesOf) =>
      val aggregateIds = aggregatesOf()
      subscriptionsState.localTx { session =>
        clearForRebuild(target)(session)
        subscriptionsState.resetVersions(subscriberName, aggregateIds)(session)
      }
      val reset = aggregateIds.toSet
      forget(reset) // the builder gives their events again
      purged = purged.without(reset)
      resetIds = resetIds.adding(aggregateIds, System.nanoTime(), ResetWindow)
      sender() ! ResetForRebuildDone(aggregateIds.size)
    case PurgeCheck(_) =>
      sender() ! PurgeCheckAnswer(projectionName, if (clearsForRebuild) None else Some("projection " + projectionName + " does not implement clearForRebuild"))
    case PurgedAggregates(_, aggregateIds) =>
      subscriptionsState.localTx(session => subscriptionsState.resetVersions(subscriberName, aggregateIds)(session))
      forget(aggregateIds.toSet)
      purged = purged.adding(aggregateIds, System.nanoTime(), options.purgedDropWindow.toNanos)
      sender() ! PurgedAggregatesForgotten(projectionName, aggregateIds.size)
    case PurgeSpace(space) =>
      Try(subscriptionsState.localTx(session => clearForRebuild(RebuildTarget.OneSpace(space))(session))) match {
        case Success(_) =>
          log.info("Projection " + projectionName + " cleared the purged space " + space.asLong)
          sender() ! SpacePurged(projectionName, space)
        case Failure(e) =>
          log.error(e, "Projection " + projectionName + " could not clear the purged space " + space.asLong)
          sender() ! Status.Failure(e)
      }
    case Retire(successor) =>
      log.info("Projection " + projectionName + " (" + subscriberName + ") is retired")
      onRetired(successor)
      delayedQueries.foreach(_.respondTo ! None)
      delayedQueries = Nil
      context.stop(self)
    case BuildFromStore(builder) =>
      building = Some(builder)
      activated = false
    case GoLive =>
      val wasBuilt = building.isDefined
      building = None
      if (wasBuilt && options.retryFailuresOnStart && failed.nonEmpty) {
        log.info("Projection " + projectionName + " is live and retries " + failed.size + " subscriptions that failed while it was built")
        retryRateLimited(failed.keys.toVector)
      }
      sender() ! ProjectionLive
    case Drain(key, token) => queues.get(key).foreach(queue => queue.scheduled match {
      // While a batch runs, the queue is drained when it ends: one batch per queue at a time.
      case Some((`token`, _)) if queue.processing => queue.scheduled = None
      case Some((`token`, reason)) => drain(key, queue, gapRecheck = reason == GapRecheck)
      case _ => () // replaced by a later schedule
    })
    case Applied(key, queueId, batch, outcome) => queues.get(key).filter(_.id == queueId) match {
      case Some(queue) => afterBatch(key, queue, batch, outcome)
      // Its queue was reset for a targeted rebuild meanwhile, whose builder gives the events again.
      case None => batch.deliveries.foreach(delivery => delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind))
    }
    case FlushGroup =>
      flushRequested = false
      flushGroup()
    case MailboxProbe(sentAt) =>
      metrics.time("reactivecqrs.projection.mailbox", metricTags, System.nanoTime() - sentAt)
      nextProbe = probeLater()
    case GetProjectionStatus => sender() ! status
    case RetryFailedSubscription(aggregateId) => sender() ! FailedSubscriptionsHandled(aggregateId, retryFailures(aggregateId))
    case RetryAllFailedSubscriptions =>
      val count = failed.size
      retryRateLimited(failed.keys.toVector)
      sender() ! FailedSubscriptionsRetried(count)
    case SkipFailedVersion(aggregateId, pastMissing) =>
      val skipped = skipFailedVersions(aggregateId, pastMissing)
      if (skipped > 0 && boundSubscriber.isDefined) context.parent ! BuildRecordSkipped
      sender() ! FailedSubscriptionsHandled(aggregateId, skipped)
    case SkipAggregateUpTo(aggregateId, aggregateType, upTo) => sender() ! skipAggregate(aggregateId, aggregateType, upTo)
    case SkipAggregate(_) => sender() ! Status.Failure(new IllegalArgumentException("SkipAggregate goes to a managed projection's supervisor, which " +
      "reads the aggregate's version from the store; projection " + projectionName + " is not managed"))
    case CannotRestore(aggregateId, reason) => cannotRestore(aggregateId, reason)
    case RetryNextFailure => retryNextFailure()
    case LoadFailures => loadFailures()
    case NothingToRepublish(aggregateId, version) => nothingAfter(aggregateId, version)
    case q: AsyncDelayedQuery => parkOrSearchAgain(q, q.searchedAt)(delayIfNotAvailableAsync(q.respondTo, q.search, q.until))
    case q: AsyncDelayedQueryCustom[_] => parkOrSearchAgain(q, q.searchedAt)(delayIfNotAvailableAsyncCustom(q.respondTo, q.search, q.found, q.until))
    case ReplayQueries =>
      queriesReplayRequested = false
      replayQueries()
  }

  // ************** Deliveries (D3, D4, D20a, D20c)

  /** One subscription of this projection to one aggregate: its listener kind and the aggregate. */
  private case class Key(subscriptionType: SubscriptionType, aggregateId: AggregateId) {
    def kind: DeliveryKind = subscriptionType match {
      case SubscriptionType.EVENTS => EventsDelivery
      case SubscriptionType.AGGREGATES => AggregatesDelivery
      case _ => AggregatesWithEventsDelivery
    }
  }

  /** A delivery waiting in its queue: its versions, its events (none for state-only listeners), the state after its
    * last version, and the bus (or builder) to answer. `startsAtSquash`: see `SequenceGate` (F98). `storedAt`: when its
    * first event was, for a delivery without events. `reference`: it came with its versions only (F365), and what its
    * listener takes, or its state, is still to be read from the store. */
  private case class Pending(versions: Seq[AggregateVersion], events: Seq[EventInfo[Any]], aggregateRoot: Option[Any],
                             respondTo: ActorRef, startsAtSquash: Boolean, fromBuilder: Boolean = false, storedAt: Option[Instant] = None,
                             reference: Boolean = false) {
    def first: AggregateVersion = versions.head
    def last: AggregateVersion = versions.last
  }

  /** Versions `from` to `to`, gathered from one or more deliveries (`parts`), applied in one transaction; `covered` are
    * deliveries whose versions all lie in the batch. All of them are acknowledged once the batch is applied. `history`:
    * the versions are below a live delivery of an aggregate whose history the subscription gets from the owner (F259,
    * F302, `historyBelow`); a delivery that goes on past them is cut, and is neither in `parts` nor in `covered`. */
  private case class Batch(aggregateType: AggregateType, applied: AggregateVersion, from: AggregateVersion, to: AggregateVersion,
                           events: Seq[EventInfo[Any]], aggregateRoot: Option[Any], parts: Seq[Pending], covered: Seq[Pending],
                           history: Boolean = false) {
    def deliveries: Seq[Pending] = parts ++ covered
    /** Every delivery came from a builder (a chunk's batch has none), or the batch is history from the owner: the events
      * are applied as a rebuild applies them. */
    def fromBuilder: Boolean = history || deliveries.forall(_.fromBuilder)
    /** When its oldest event was stored. */
    def storedAt: Option[Instant] = events.headOption.map(_.timestamp).orElse(parts.headOption.flatMap(_.storedAt))
  }

  private sealed trait DrainReason
  private case object GroupingDelay extends DrainReason // ends early when a delivery that must not wait arrives
  private case object RetryBackOff extends DrainReason
  private case object GapRecheck extends DrainReason     // ends early when any delivery arrives: it may fill the gap

  private case class Drain(key: Key, token: Int)
  private case class Applied(key: Key, queueId: Int, batch: Batch, outcome: Try[Unit])
  private case object RetryNextFailure
  private case object LoadFailures

  /** The deliveries of one subscription waiting to be applied, and what happens to them now. Removed when idle, so the
    * queues hold only aggregates with work in progress (F15). `retryOf` is a recorded failure being retried: it is
    * cleared once a batch reaches its version. */
  private class Queue(val aggregateType: AggregateType, val id: Int) {
    var pending = Vector[Pending]()
    var processing = false
    var failedAttempts = 0
    var scheduled: Option[(Int, DrainReason)] = None
    var gapRequestedFrom: Option[AggregateVersion] = None
    var gapRequestedAt = 0L // System.nanoTime of the last request
    var gapRequests = 0     // requests for the current gap
    var gapSince = 0L       // System.nanoTime when the current gap was found
    var retryOf: Option[SubscriptionFailure] = None
    var refused: Option[Refused] = None // by the database, since its last batch that was applied or failed by itself
    def idle: Boolean = pending.isEmpty && !processing && scheduled.isEmpty && gapRequestedFrom.isEmpty && retryOf.isEmpty
  }

  /** F301: the database refuses a queue's work, for a reason of its own: `since` and `sinceNanos`, when it began; again
    * from the first refusal of the work itself (`tried`), and from the first that may be for its own statements (`alone`),
    * as what was refused before it says nothing about the work (F377). `kind`: `None` for a failure to read the applied version that is none of the known kinds. `alone`: the reason may be
    * this queue's own statements, so its batch goes alone; `triedAt`, when it last did. */
  private case class Refused(kind: Option[DatabaseFailure], error: String, since: Instant, sinceNanos: Long, tried: Boolean, alone: Boolean, triedAt: Long)

  /** Notes the refusal. `tried`: it was the queue's own work that was refused, not another's before it. */
  private def refusedBy(queue: Queue, e: Throwable, tried: Boolean): Refused = {
    val now = System.nanoTime()
    val kind = DatabaseFailure.of(e)
    val own = tried && kind.exists(!_.everything)
    val before = queue.refused.filter(r => (r.tried || !tried) && (r.alone || !own))
    val first = before.getOrElse(Refused(kind, "", Instant.now, now, tried, alone = false, now))
    val refused = first.copy(kind = kind, error = Errors.describe(e), alone = first.alone || own, triedAt = if (tried) now else first.triedAt)
    queue.refused = Some(refused)
    refused
  }

  private val queues = mutable.HashMap[Key, Queue]()
  private val failed = mutable.LinkedHashMap[Key, SubscriptionFailure]()
  private var failuresToRetry = Vector[Key]()
  private var purged = PurgedIds.empty // R17
  // F259, F302: the first version delivered live to a subscription that then has nothing of the aggregate and gets its
  // history from the owner: what lies below is history, applied as a rebuild applies it. That is so for an aggregate this
  // instance reset (`resetIds`), and for old events of a projection that was added when they were delivered already. It is
  // not so where an event only overtook the one before it (two nodes), nor for a failure retried at the first version:
  // those versions were never applied, so their side effects are still to come. Kept until the history is applied, also
  // while the subscription is failed.
  private val historyBelow = mutable.HashMap[Key, AggregateVersion]()
  private var resetIds = PurgedIds.empty
  private val oldBefore = Instant.now.minus(java.time.Duration.ofHours(1))
  private var eventBus: Option[ActorRef] = None
  private var unchanged = false // F153: ServeUnchanged
  private var failuresLoaded = false
  private var building: Option[ActorRef] = None // the builder, while the projection is built from the store (D57)
  private var drainTokens = 0
  private var queueIds = 0

  // Missing versions come from the builder while the projection is built, and from the aggregate's owner otherwise.
  private def republisher: Option[ActorRef] = building.orElse(eventBus)

  private def queueFor(key: Key, aggregateType: AggregateType): Queue = queues.getOrElseUpdate(key, {
    queueIds += 1
    new Queue(aggregateType, queueIds)
  })

  private def receiveDelivery(key: Key, aggregateType: AggregateType, delivery: Pending): Unit = {
    if (delivery.versions.isEmpty) {
      log.warning("Projection " + projectionName + " received a delivery without events for aggregate " + key.aggregateId.asLong)
    } else if (purged.contains(key.aggregateId, System.nanoTime())) {
      // R17: the aggregate's organization was purged; a delivery still on its way writes nothing.
      delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind)
    } else if (unchanged) {
      // F153: the new build, subscribed before this one left, takes it.
      delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind)
    } else if (building.isDefined && !removesAggregate(key, delivery)) {
      // D57: the builder reads these events from the store, the bulk pass or the reconciliation after GoLive.
      delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind)
    } else if (failed.contains(key)) {
      delivery.respondTo ! MessageFailed(self, key.aggregateId, delivery.versions, failed(key).error, key.kind)
    } else {
      eventBus = Some(delivery.respondTo)
      enqueue(key, aggregateType, delivery)
    }
  }

  // The aggregates' waiting deliveries are answered, and their queues and failures dropped.
  private def forget(aggregateIds: Set[AggregateId], keepFailures: Boolean = false): Unit = {
    queues.filter { case (key, _) => aggregateIds.contains(key.aggregateId) }.foreach { case (key, queue) =>
      queue.pending.foreach(delivery => delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind))
      if (keepFailures) queue.retryOf.foreach(failure => failed += key -> failure)
    }
    queues --= queues.keys.filter(key => aggregateIds.contains(key.aggregateId))
    historyBelow --= historyBelow.keys.filter(key => aggregateIds.contains(key.aggregateId))
    if (!keepFailures) failed --= failed.keys.filter(key => aggregateIds.contains(key.aggregateId))
    failuresToRetry = failuresToRetry.filterNot(key => aggregateIds.contains(key.aggregateId))
  }

  // F201: the owner has nothing after `version`. A gap asked from beyond it closes; a failure being retried whose version
  // the aggregate never reached was stale (recorded as missing versions that do not exist), and is cleared.
  private def nothingAfter(aggregateId: AggregateId, version: AggregateVersion): Unit =
    queues.filter { case (key, queue) => key.aggregateId == aggregateId && queue.gapRequestedFrom.exists(_ > version) }.foreach { case (key, queue) =>
      queue.gapRequestedFrom = None
      queue.retryOf.filter(_.version > version).foreach(clearRetried(key, queue, _))
      if (queue.scheduled.exists(_._2 == GapRecheck)) queue.scheduled = None
      forgetIfIdle(key, queue)
    }

  // CR-4: the aggregate's owner cannot restore it, so the versions asked of it will not come: the subscriptions waiting
  // for them give up now, with that cause, instead of after `gapGiveUpAfter`.
  private def cannotRestore(aggregateId: AggregateId, reason: String): Unit =
    queues.toSeq.filter { case (key, queue) => key.aggregateId == aggregateId && queue.gapRequestedFrom.isDefined }.foreach { case (key, queue) =>
      giveUp(key, queue, queue.aggregateType, queue.gapRequestedFrom.get, "the aggregate cannot be restored: " + reason, None)
    }

  // R17: whether the projection's class implements clearForRebuild; the default refuses every target.
  private def clearsForRebuild: Boolean =
    getClass.getMethod("clearForRebuild", classOf[RebuildTarget], classOf[DBSession]).getDeclaringClass != classOf[ProjectionActor]

  // F111: a delivery that removes its aggregate is applied even while the projection is built: a permanent delete takes
  // the aggregate's events out of the store once every subscriber has it, so no builder could deliver it later. A state
  // listener sees a removal as no state. No removal comes by reference (F365).
  private def removesAggregate(key: Key, delivery: Pending): Boolean = key.subscriptionType match {
    case _ if delivery.reference => false
    case SubscriptionType.AGGREGATES => delivery.aggregateRoot.isEmpty
    case _ => delivery.events.exists(_.event.isInstanceOf[PermanentDeleteEvent[_]])
  }

  private def enqueue(key: Key, aggregateType: AggregateType, delivery: Pending): Unit = {
    val queue = queueFor(key, aggregateType)
    queue.pending :+= delivery
    options.eventsLogger.filter(_.isDebugEnabled).foreach(_.debug(s"$className ${key.aggregateId.asLong} received ${delivery.versions.map(_.asInt).mkString(",")}"))
    if (!queue.processing && !due.contains(key)) queue.scheduled.map(_._2) match {
      case None => if (mayWait(delivery)) schedule(key, queue, options.groupUpdatesDelayMillis.millis, GroupingDelay) else drain(key, queue)
      case Some(GroupingDelay) => if (!mayWait(delivery)) drain(key, queue)
      case Some(GapRecheck) => drain(key, queue)
      case Some(RetryBackOff) => () // re-deliveries during the retries wait for them (D20a)
    }
  }

  // Grouping (groupUpdatesDelayMillis): live deliveries wait to be applied together, except early versions and
  // events that must be applied at once.
  private def mayWait(delivery: Pending): Boolean =
    options.groupUpdatesDelayMillis > 0 && !delivery.fromBuilder && delivery.first.asInt >= options.minimumDelayVersion &&
      !delivery.events.exists(e => options.eventsToProcessImmediately.contains(e.event.getClass))

  private def schedule(key: Key, queue: Queue, after: FiniteDuration, reason: DrainReason): Unit = {
    drainTokens += 1
    queue.scheduled = Some((drainTokens, reason))
    context.system.scheduler.scheduleOnce(after, self, Drain(key, drainTokens))(context.dispatcher)
  }

  // With groups the queue is drained at the next flush, its version read with the others' (D61); a gap check reads it
  // at once, as it may ask for the missing versions again. A version that cannot be read is the store's fault, not the
  // listener's: it is read again later, without counting as a failure.
  private def drain(key: Key, queue: Queue, gapRecheck: Boolean = false): Unit = {
    queue.scheduled = None
    if (grouping && !gapRecheck) {
      due += key
      if (due.size >= options.maxBatchesPerTransaction) flushGroup() else requestFlush()
    } else Try(appliedVersion(key)) match {
      case Success(applied) => drainFrom(key, queue, applied, gapRecheck)
      case Failure(e) =>
        refusedBy(queue, e, tried = false)
        log.warning("Projection " + projectionName + " could not read its version of aggregate " + key.aggregateId.asLong + ", trying again: " + Errors.describe(e))
        schedule(key, queue, options.retries.max, RetryBackOff)
    }
  }

  // Runs the gate over the waiting deliveries in the order of their first versions: deliveries applied before are
  // acknowledged, the versions after the applied one form one batch, and deliveries after a gap wait for the missing
  // versions. A retried failure waits for its version like a gap until a batch reaches it.
  private def drainFrom(key: Key, queue: Queue, applied: AggregateVersion, gapRecheck: Boolean): Unit = {
    // F201: a failure being retried whose version is applied already (its record outlived the batch that applied it) is
    // cleared, not asked for again: there may be nothing after it to ask for.
    queue.retryOf.filter(_.version <= applied).foreach(clearRetried(key, queue, _))
    var next = applied
    var parts = Vector[(Pending, AggregateVersion)]() // a delivery and the first version it adds
    var cut = Option.empty[Pending] // F302: the last of `parts`, when it goes on past the history
    var historyEnds = false // the batch is the history whole; what is live is applied next
    var covered = Vector[Pending]()
    var waiting = Vector[Pending]()
    var gap: Option[AggregateVersion] = None

    queue.pending.sortBy(_.first.asInt).foreach { delivery =>
      if (gap.isDefined || historyEnds) {
        waiting :+= delivery
      } else if (delivery.last <= applied) {
        delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind)
      } else SequenceGate.decide(next, delivery.first, delivery.last, delivery.startsAtSquash) match {
        case AlreadyApplied => covered :+= delivery // all its versions are in this batch
        case Apply(from, to) => historyBelow.get(key).filter { live =>
          val first = parts.headOption.getOrElse(delivery -> from)
          first._2 < live && live <= to && isHistory(key, first)
        } match {
          case Some(live) =>
            historyEnds = true
            waiting :+= delivery
            if (from < live) {
              parts :+= (delivery -> from)
              cut = Some(delivery)
              next = AggregateVersion(live.asInt - 1)
            }
          case None =>
            parts :+= (delivery -> from)
            next = to
        }
        case Gap(from) =>
          gap = Some(from)
          waiting :+= delivery
          if (applied == AggregateVersion.ZERO && !delivery.fromBuilder && queue.retryOf.isEmpty && !historyBelow.contains(key) && mayHaveHistory(key))
            historyBelow += key -> delivery.first
      }
    }
    queue.pending = waiting
    if (gap.isEmpty && parts.isEmpty && queue.retryOf.exists(_.version > applied)) gap = Some(next.increment)

    gap match {
      case Some(from) => requestMissingVersions(key, queue, from, gapRecheck, mayGiveUp = parts.isEmpty) // apply what can be applied first
      case None => queue.gapRequestedFrom = None
    }

    val unread = contentsMissing(key, parts.map(_._1))
    if (unread.nonEmpty) {
      queue.pending = parts.map(_._1).filterNot(delivery => cut.exists(_ eq delivery)) ++ covered ++ waiting // the cut one waits too
      readContents(key, queue, unread, parts.head._2)
    } else if (parts.nonEmpty) {
      // The batch starts after the applied version, or at a squash event the subscriber never reached (F98).
      val batch = Batch(queue.aggregateType, applied, parts.head._2, next,
        parts.flatMap { case (delivery, from) => delivery.events.dropWhile(_.version < from).takeWhile(_.version <= next) },
        parts.last._1.aggregateRoot, parts.map(_._1).filterNot(delivery => cut.exists(_ eq delivery)), covered,
        history = historyBelow.get(key).exists(parts.head._2 < _) && isHistory(key, parts.head))
      queue.processing = true
      executionContext match {
        case Some(ec) =>
          val queueId = queue.id
          Future(run(workOf(key, batch)))(ec).onComplete(outcome => self ! Applied(key, queueId, batch, outcome))(context.dispatcher)
        case None => addToGroup(key, queue, batch)
      }
    } else {
      forgetIfIdle(key, queue)
    }
  }

  // ************** Deliveries by reference (F365)

  /** What a batch lacks of a delivery that came by reference: its events, the state after it, or both. */
  private case class Unread(delivery: Pending, events: Boolean, state: Boolean)
  /** `from`: the first version the batch would have applied (F376). */
  private case class ContentsRead(key: Key, queueId: Int, from: AggregateVersion, outcome: Try[Seq[(Unread, Option[DeliveryContent])]])

  // Its state is read of the last delivery only: a batch gives its listener one state, the last.
  private def contentsMissing(key: Key, parts: Vector[Pending]): Seq[Unread] = if (!parts.exists(_.reference)) Nil else {
    parts.filter(_.reference)
      .map(p => Unread(p, key.subscriptionType != SubscriptionType.AGGREGATES && p.events.isEmpty, key.subscriptionType != SubscriptionType.EVENTS && (p eq parts.last)))
      .filter(u => u.events || u.state)
  }

  // Read off this actor's thread, of a few aggregates at a time; the queue applies nothing meanwhile, and takes the
  // aggregate's later deliveries, which would be a gap without this one.
  private val ReadsAtOnce = 4
  private var readsRunning = 0
  private val readsWaiting = mutable.Queue[() => Unit]()

  private def readContents(key: Key, queue: Queue, unread: Seq[Unread], from: AggregateVersion): Unit = {
    queue.processing = true
    val (queueId, aggregateType) = (queue.id, queue.aggregateType)
    readsWaiting.enqueue(() => Future {
      val reader = DeliveryContents(system).of(aggregateType)
      unread.map(u => u -> reader.read(key.aggregateId, u.delivery.first, u.delivery.last, u.events, u.state))
    }(system.dispatchers.lookup(BlockingDispatcher.projections)).onComplete(read => self ! ContentsRead(key, queueId, from, read))(context.dispatcher))
    startReads()
  }

  private def startReads(): Unit = while (readsRunning < ReadsAtOnce && readsWaiting.nonEmpty) {
    readsRunning += 1
    readsWaiting.dequeue()()
  }

  private def contentsRead(read: ContentsRead): Unit = {
    readsRunning -= 1
    startReads()
    queues.get(read.key).filter(_.id == read.queueId).foreach { queue =>
      queue.processing = false
      read.outcome match {
        case Success(contents) =>
          val (found, gone) = contents.partition(_._2.isDefined)
          queue.pending = queue.pending.filterNot(p => gone.exists(_._1.delivery eq p)).map(p => found.find(_._1.delivery eq p).fold(p) {
            case (u, content) => p.copy(events = if (u.events) content.get.events else p.events, aggregateRoot = content.get.aggregateRoot,
              reference = !u.state && read.key.subscriptionType != SubscriptionType.EVENTS)
          })
          // The store has them no more: a squash or a delete came after them. The owner publishes what there is instead, and
          // the bus waits for them no longer, without an acknowledgement (F379).
          gone.foreach { case (u, _) => u.delivery.respondTo ! MessageGone(self, read.key.aggregateId, u.delivery.versions, read.key.kind) }
          gone.headOption.foreach { case (u, _) =>
            republisher.foreach(_ ! RequestRepublish(self, queue.aggregateType, read.key.aggregateId, u.delivery.first))
          }
          drain(read.key, queue)
        // At the first version not applied: a failure at one that is applied already would be cleared without the others.
        case Failure(e) if Errors.transient(e) => databaseRefused(read.key, queue, read.from, e, tried = true)
        case Failure(e) => giveUp(read.key, queue, queue.aggregateType, read.from, Errors.describe(e), Some(e))
      }
    }
  }

  private val ResetWindow = 1.day.toNanos

  // A managed projection's build has every aggregate that existed, so one it has nothing of is new, unless it was reset.
  private def mayHaveHistory(key: Key): Boolean =
    resetIds.contains(key.aggregateId, System.nanoTime()) || boundSubscriber.isEmpty && key.subscriptionType != SubscriptionType.AGGREGATES

  // Of a projection added late, only events stored well before this instance started: a newer one may have been overtaken.
  private def isHistory(key: Key, first: (Pending, AggregateVersion)): Boolean = resetIds.contains(key.aggregateId, System.nanoTime()) ||
    first._1.events.find(_.version >= first._2).exists(_.timestamp.isBefore(oldBefore))

  // D20c: the owner re-publishes from `from` to this projection only, in parts (a long gap is filled part by part, each
  // new gap start asked at once). An unanswered request is repeated after `gapRequestRepeat`, then doubling up to five
  // minutes, however many deliveries arrive meanwhile: a busy projection may not have reached the answer yet. A gap
  // still open after `gapGiveUpAfter` is recorded as a failure, so it is visible and can be retried or skipped.
  private def requestMissingVersions(key: Key, queue: Queue, from: AggregateVersion, gapRecheck: Boolean, mayGiveUp: Boolean): Unit = {
    val now = System.nanoTime()
    val sameGap = queue.gapRequestedFrom.contains(from)
    if (!sameGap) {
      queue.gapRequests = 0
      queue.gapSince = now
    }
    if (mayGiveUp && sameGap && now - queue.gapSince >= options.gapGiveUpAfter.toNanos) {
      // F402: a retried failure of versions the store lacks is still that, with the end of its hole: a skip passes it whole.
      val hole = queue.retryOf.flatMap(failure => io.reactivecqrs.core.projection.MissingVersions.endOf(failure.error)).filter(_ >= from)
      giveUp(key, queue, queue.aggregateType, from, hole.fold(MissingVersions + from.asInt + " are missing: asked " + queue.gapRequests +
        " times in " + options.gapGiveUpAfter + " without an answer")(io.reactivecqrs.core.projection.MissingVersions.fromStore(from, _)), None)
    } else {
      if (!sameGap || gapRecheck) {
        republisher.foreach(_ ! RequestRepublish(self, queue.aggregateType, key.aggregateId, from))
        if (!sameGap) log.info("Projection " + projectionName + " asks for versions from " + from.asInt + " of " + queue.aggregateType.simpleName + " " + key.aggregateId.asLong)
        queue.gapRequestedFrom = Some(from)
        queue.gapRequestedAt = now
        queue.gapRequests += 1
      }
      val wait = gapRequestRepeats.delay(queue.gapRequests + 1)
      schedule(key, queue, math.max(wait.toNanos - (now - queue.gapRequestedAt), 0L).nanos, GapRecheck)
    }
  }

  private val gapRequestRepeats = Backoff(options.gapRequestRepeat, 5.minutes, maxAttempts = Int.MaxValue)

  // How a failure of versions that never came starts: it is not a version the listener failed on (F201).
  private val MissingVersions = io.reactivecqrs.core.projection.MissingVersions.Prefix

  // `tried`: false for a batch that was not tried, as the ones before it were refused (F303).
  private def afterBatch(key: Key, queue: Queue, batch: Batch, outcome: Try[Unit], tried: Boolean = true): Unit = {
    queue.processing = false
    outcome match {
      case Success(_) =>
        batch.deliveries.foreach(delivery => delivery.respondTo ! MessageAck(self, key.aggregateId, delivery.versions, key.kind))
        val measures = metrics
        measures.count("reactivecqrs.projection.applied", metricTags, batch.to.asInt - batch.from.asInt + 1L)
        // M1: how far the read model was behind; what a rebuild applies is old by its nature.
        if (!batch.fromBuilder) batch.storedAt.foreach(at =>
          measures.time("reactivecqrs.projection.age", metricTags, math.max(java.time.Duration.between(at, Instant.now).toNanos, 0L)))
        options.eventsLogger.filter(_.isDebugEnabled).foreach(_.debug(s"$className ${key.aggregateId.asLong} applied ${batch.from.asInt}-${batch.to.asInt}"))
        queue.failedAttempts = 0
        queue.refused = None
        if (historyBelow.get(key).exists(_ <= batch.to.increment)) historyBelow -= key // F259: what follows is live
        queue.retryOf.filter(_.version <= batch.to).foreach(clearRetried(key, queue, _))
        requestQueriesReplay()
        // Deliveries that arrived meanwhile may fill a gap, so they are looked at now, not at the gap's next check.
        if (queue.pending.nonEmpty || queue.retryOf.isDefined) drain(key, queue) else forgetIfIdle(key, queue)
      case Failure(e) if Errors.transient(e) =>
        // F254: the database's failure, not the listener's: tried again, without counting it, so a database that is down
        // for a while leaves no failure records behind. F301: one that goes on is recorded, as nobody may be waiting for
        // it: a statement that always times out, or another database a listener writes to.
        queue.pending = batch.deliveries.toVector ++ queue.pending
        databaseRefused(key, queue, batch.from, e, tried)
      case Failure(e) =>
        queue.failedAttempts += 1
        queue.refused = None
        queue.pending = batch.deliveries.toVector ++ queue.pending
        if (options.retries.exhausted(queue.failedAttempts)) {
          giveUp(key, queue, batch.aggregateType, batch.from, Errors.describe(e), Some(e))
        } else {
          // One warning per failing batch; its retries log at debug level, so a problem across many aggregates does not flood the log.
          val message = "Projection " + projectionName + " failed on " + batch.aggregateType.simpleName + " " + key.aggregateId.asLong +
            " versions " + batch.from.asInt + "-" + batch.to.asInt + " (attempt " + queue.failedAttempts + "), retrying: " + Errors.describe(e)
          if (queue.failedAttempts == 1) log.warning(message) else log.debug(message)
          metrics.count("reactivecqrs.projection.retries", metricTags + ("cause" -> "listener"), 1L)
          schedule(key, queue, options.retries.delay(queue.failedAttempts + 1), RetryBackOff)
        }
    }
  }

  private def databaseRefused(key: Key, queue: Queue, from: AggregateVersion, e: Throwable, tried: Boolean): Unit = {
    val refused = refusedBy(queue, e, tried)
    val now = System.nanoTime()
    if (tried && now - refused.sinceNanos >= options.databaseGiveUpAfter.toNanos) {
      giveUp(key, queue, queue.aggregateType, from, "the database refused it for " + options.databaseGiveUpAfter + ": " + refused.error, Some(e))
    } else {
      if (now - lastTransientLog >= TransientLogInterval) {
        lastTransientLog = now
        log.warning("Projection " + projectionName + " waits for the database: " + refused.kind.fold("")(_.text) + " (" + refused.error +
          "); its batches are tried again every " + options.retries.max)
      }
      if (tried) metrics.count("reactivecqrs.projection.retries", metricTags + ("cause" -> "database"), 1L)
      schedule(key, queue, options.retries.max, RetryBackOff)
    }
  }

  // D20a: the failure is stored with the first version not applied, then the waiting deliveries and every later one of
  // the aggregate get MessageFailed, so the owner's outbox rows can go, until the failure is retried or skipped. While
  // the failure cannot be stored (the database is down) nothing is answered: the rows stay, and the batch is tried again.
  private def giveUp(key: Key, queue: Queue, aggregateType: AggregateType, version: AggregateVersion, error: String, cause: Option[Throwable]): Unit = {
    val failure = SubscriptionFailure(key.subscriptionType, aggregateType, key.aggregateId, version, error, Instant.now)
    Try(subscriptionsState.recordFailure(subscriberName, failure)) match {
      case Success(_) =>
        metrics.count("reactivecqrs.projection.failed", metricTags, 1L)
        val message = "Projection " + projectionName + " gave up on " + aggregateType.simpleName + " " + key.aggregateId.asLong + " at version " +
          version.asInt + " (" + error + "); deliveries of it fail until it is retried or skipped"
        cause match {
          case Some(e) => log.error(e, message)
          case None => log.error(message)
        }
        failed += key -> failure
        queue.pending.foreach(delivery => delivery.respondTo ! MessageFailed(self, key.aggregateId, delivery.versions, error, key.kind))
        queues -= key
      case Failure(storeError) =>
        log.error(storeError, "Projection " + projectionName + " could not record its failure on aggregate " + key.aggregateId.asLong +
          "; its deliveries wait and it tries again")
        queue.failedAttempts = options.retries.maxAttempts - 1 // the next failure gives up at once
        schedule(key, queue, options.retries.max, RetryBackOff)
    }
  }

  private var lastTransientLog = 0L
  private val TransientLogInterval = 1.minute.toNanos

  // F201: a retried failure whose version is applied is cleared; until its record goes, the queue keeps it, so the clear
  // is tried again (a record left behind would come back at the next start as a gap that never fills).
  private def clearRetried(key: Key, queue: Queue, failure: SubscriptionFailure): Unit =
    Try(subscriptionsState.autoCommit(subscriptionsState.clearFailure(subscriberName, key.subscriptionType, key.aggregateId)(_))) match {
      case Success(_) =>
        queue.retryOf = None
        failureCleared(failure)
        if (boundSubscriber.isDefined) context.parent ! BuildFailureCleared(key.aggregateId) // CR-4: its build's record goes
        log.info("Projection " + projectionName + " recovered from its failure on " + failure.aggregateType.simpleName + " " + key.aggregateId.asLong)
      case Failure(e) =>
        log.error(e, "Projection " + projectionName + " applied the failed version of aggregate " + key.aggregateId.asLong +
          " but could not clear its failure record; it tries again")
        schedule(key, queue, options.retries.max, RetryBackOff)
    }

  private def forgetIfIdle(key: Key, queue: Queue): Unit = {
    if (queue.pending.isEmpty && !queue.processing) queue.refused = None // nothing of it waits for the database
    if (queue.idle) queues -= key
  }

  private def appliedVersion(key: Key): AggregateVersion = subscriptionsState.lastVersion(subscriberName, key.subscriptionType, key.aggregateId)

  private def advance(key: Key, from: AggregateVersion, to: AggregateVersion)(session: DBSession): Unit =
    subscriptionsState.newVersion(subscriberName, key.subscriptionType, key.aggregateId, from, to)(session)

  /** A batch with its listener's work. */
  private case class Work(key: Key, batch: Batch, noTransaction: Boolean, apply: DBSession => Unit)

  // A state listener is told the aggregate is created when the subscription starts with this batch: at version 1, at
  // the squash event (F98) or with a whole state (D62). F262: what the listener's first part (F109) asks to run after the
  // commit goes with its work, into the transaction of its second part; work made again leaves it behind.
  private def workOf(key: Key, batch: Batch): Work = Errors.contained { // F387
    val early = mutable.ArrayBuffer[() => Unit]()
    val outer = afterCommitActions.get
    afterCommitActions.set(early)
    val work = try madeWork(key, batch) finally afterCommitActions.set(outer)
    if (early.isEmpty) work else work.copy(apply = session => { early.foreach(action => afterCommit(action())); work.apply(session) })
  }

  private def madeWork(key: Key, batch: Batch): Work = asHistory(batch.fromBuilder) {
    val id = key.aggregateId
    key.subscriptionType match {
      case SubscriptionType.EVENTS =>
        val listener = eventListenersMap(batch.aggregateType)
        Work(key, batch, listener.options.noTransaction, listener.listener(id, batch.events))
      case SubscriptionType.AGGREGATES =>
        val listener = aggregateListenersMap(batch.aggregateType)
        Work(key, batch, listener.options.noTransaction, listener.listener(id, batch.to, batch.applied == AggregateVersion.ZERO, batch.aggregateRoot))
      case _ =>
        val listener = aggregateWithEventListenersMap(batch.aggregateType)
        Work(key, batch, listener.options.noTransaction, listener.listener(id, batch.to, batch.aggregateRoot, batch.events))
    }
  }

  // The listener and the subscription's new version commit together; a listener without a transaction runs first and
  // the version is written after it, so such a listener may see a batch again if that write fails (at least once).
  private def run(work: Work): Unit = if (work.noTransaction) committing {
    asHistory(work.batch.fromBuilder)(work.apply(null)) // no session: the listener does not write to the database
    subscriptionsState.autoCommit(advance(work.key, work.batch.applied, work.batch.to))
  } else {
    runTogether(Seq(work))
  }

  // D61, D100: keep sequential advancement for live creates, repeated keys and nontransactional listeners.
  private[reactivecqrs] def newWriteTrace(): LocalWriteTrace = null

  private def runTogether(works: Seq[Work]): Unit = {
    val from = System.nanoTime()
    val trace = newWriteTrace()
    if (trace != null) {
      trace.began = from
      trace.dueKeys = due.size + group.size
    }
    commitTogether(works, trace)
    val (measures, tags) = (metrics, metricTags + ("work" -> (if (works.forall(_.batch.fromBuilder)) "build" else "live")))
    measures.time("reactivecqrs.projection.transaction", tags, System.nanoTime() - from)
    measures.count("reactivecqrs.projection.batches", tags, works.size)
  }

  private def commitTogether(works: Seq[Work], trace: LocalWriteTrace): Unit = committing(subscriptionsState.localTx { session =>
    if (trace != null) trace.entered = System.nanoTime()
    def listen(work: Work): Unit = {
      val start = if (trace == null) 0L else System.nanoTime()
      asHistory(work.batch.fromBuilder)(work.apply(if (work.noTransaction) null else session))
      if (trace != null) {
        trace.listener += System.nanoTime() - start
        trace.events += work.batch.events.size
        trace.versions += work.batch.to.asInt - work.batch.applied.asInt
      }
    }
    // At low arrival rates the plan and lock overhead of a VALUES join can exceed a few point updates.
    def canGroup = works.forall(w => !w.noTransaction && w.batch.applied != AggregateVersion.ZERO) ||
      works.forall(w => !w.noTransaction && w.batch.fromBuilder && w.batch.applied == AggregateVersion.ZERO)
    if (works.size >= 8 && canGroup && works.distinctBy(_.key).size == works.size) {
      if (trace != null) trace.grouped = true
      subscriptionsState.advanceGroup(subscriberName, works) { work =>
        listen(work)
        VersionChange(work.key.subscriptionType, work.key.aggregateId, work.batch.applied, work.batch.to)
      }(session)
    } else works.foreach { work =>
      listen(work)
      advance(work.key, work.batch.applied, work.batch.to)(session)
    }
    if (trace != null) trace.leaving = System.nanoTime()
  })

  // F161: what listeners ask to run after their transaction, kept for the attempt at work on its thread (the actor's,
  // or a pool's in parallel mode, where the listener runs too).
  private val afterCommitActions = new ThreadLocal[mutable.ArrayBuffer[() => Unit]]

  /** Runs `action` once the transaction of the listener calling it has committed, and never if it rolls back: a batch
    * may be tried several times, or applied again on its own after its group failed (D61). In either part of a two-part
    * listener (F109, F262); outside a listener it runs at once. Subscribable projections push their updates this way (F161). */
  protected def afterCommit(action: => Unit): Unit = Option(afterCommitActions.get) match {
    case Some(actions) => actions += (() => action)
    case None => action
  }

  // F387: a listener that overflows its stack fails its batch; as a fatal error it would end every node it is delivered to.
  private def committing(attempt: => Unit): Unit = Errors.contained {
    val actions = mutable.ArrayBuffer[() => Unit]()
    afterCommitActions.set(actions)
    try attempt finally afterCommitActions.remove()
    actions.foreach(action => Try(action()).failed.foreach(e => log.error(e, "Projection " + projectionName + " failed on an action after a commit")))
  }

  // ************** Groups of batches (D61, F93)

  // Without parallel processing, the queues that get deliveries while deliveries keep arriving are drained together:
  // once the deliveries already in the mailbox are taken (a FlushGroup sent after them), before any other message, or
  // when `maxBatchesPerTransaction` queues are due. Their versions are read at once, one read per listener kind, and
  // their batches run in transactions of up to `maxBatchesPerTransaction`. A batch stays its queue's batch at work until
  // then, so a queue still applies one batch at a time. A group that fails runs again one batch at a time, so each batch
  // keeps its own retries and failure (D20a); one the database refuses for a reason that holds for any work waits whole
  // (F303). A listener without a transaction runs alone: another aggregate's failure
  // must not repeat its side effects.
  private case object FlushGroup
  private case class Grouped(queue: Queue, work: Work)
  private val grouping = executionContext.isEmpty && options.maxBatchesPerTransaction > 1
  private val due = mutable.LinkedHashSet[Key]() // queues to drain at the next flush
  private var group = Vector[Grouped]()
  private var flushRequested = false
  private var flushing = false

  private def takenWhileGrouping(message: Any): Boolean = message match {
    case _: IdentifiableEvents[_] | _: AggregateWithType[_] | _: AggregateWithTypeAndEvents[_] | _: DeliveryByReference | _: ContentsRead | _: Drain |
         RetryNextFailure | FlushGroup | _: MailboxProbe => true
    case _ => false
  }

  private def requestFlush(): Unit = if (!flushRequested && !flushing) {
    flushRequested = true
    self ! FlushGroup
  }

  // A listener that fails while it makes its work fails the batch, as one that fails in it.
  private def addToGroup(key: Key, queue: Queue, batch: Batch): Unit = Try(workOf(key, batch)) match {
    case Failure(e) => afterBatch(key, queue, batch, Failure(e))
    case Success(work) if work.noTransaction || !grouping => afterBatch(key, queue, batch, Try(run(work)))
    case Success(work) =>
      group :+= Grouped(queue, work)
      if (group.size >= options.maxBatchesPerTransaction) flushGroup() else requestFlush()
  }

  // Applying a batch may make its queue due again (deliveries that waited behind it), so this goes on until nothing is
  // left; no message arrives meanwhile.
  private def flushGroup(): Unit = if (!flushing) {
    flushing = true
    try {
      while (due.nonEmpty || group.nonEmpty) {
        drainDue()
        applyGroup()
      }
    } finally {
      flushing = false
    }
  }

  private def drainDue(): Unit = if (due.nonEmpty) {
    val waiting = due.toVector.flatMap(key => queues.get(key).filterNot(_.processing).map(key -> _))
    due.clear()
    Try(waiting.groupBy(_._1.subscriptionType).flatMap { case (subscriptionType, ofKind) =>
      subscriptionsState.lastVersions(subscriberName, subscriptionType, ofKind.map(_._1.aggregateId), cache = true)
        .map { case (id, version) => Key(subscriptionType, id) -> version }
    }) match {
      case Success(applied) => waiting.foreach { case (key, queue) => drainFrom(key, queue, applied(key), gapRecheck = false) }
      case Failure(e) =>
        log.warning("Projection " + projectionName + " could not read its versions of " + waiting.size + " aggregates, trying again: " + Errors.describe(e))
        waiting.foreach { case (key, queue) =>
          refusedBy(queue, e, tried = false)
          schedule(key, queue, options.retries.max, RetryBackOff)
        }
    }
  }

  private def applyGroup(): Unit = while (group.nonEmpty) {
    val (taken, rest) = group.splitAt(options.maxBatchesPerTransaction)
    group = rest
    // F301: a batch whose own statement the database refused before does not fail the others again: it goes alone.
    val (alone, grouped) = taken.partition(_.queue.refused.exists(_.alone))
    if (grouped.nonEmpty) Try(runTogether(grouped.map(_.work))) match {
      case Failure(e) if grouped.size > 1 && !refusesEverything(e) =>
        log.debug("Projection " + projectionName + " failed on a group of " + grouped.size + " batches; they are applied one at a time: " + Errors.describe(e))
        metrics.count("reactivecqrs.projection.fallbacks", metricTags, 1L)
        applyOneByOne(grouped ++ alone)
      case outcome =>
        grouped.foreach(g => afterBatch(g.work.key, g.queue, g.work.batch, outcome))
        applyOneByOne(alone)
    } else applyOneByOne(alone)
  }

  private def refusesEverything(e: Throwable): Boolean = DatabaseFailure.of(e).exists(_.everything)

  // F303: each attempt may wait for a connection or a statement's timeout, and nothing else is applied meanwhile: after a
  // refusal that holds for any work, or three refusals one after the other, the rest waits. It goes first the next time:
  // those never refused in a group, the others by when they were last tried.
  private def applyOneByOne(batches: Vector[Grouped]): Unit = {
    var refusals = 0
    var stoppedBy: Option[Throwable] = None
    batches.sortBy(_.queue.refused.fold(Long.MinValue)(_.triedAt)).foreach { g =>
      stoppedBy match {
        case Some(e) => afterBatch(g.work.key, g.queue, g.work.batch, Failure(e), tried = false)
        case None =>
          val outcome = Try(run(workOf(g.work.key, g.work.batch)))
          outcome match {
            case Failure(e) if Errors.transient(e) =>
              refusals += 1
              if (refusals == 3 || refusesEverything(e)) stoppedBy = Some(e)
            case _ => refusals = 0
          }
          afterBatch(g.work.key, g.queue, g.work.batch, outcome)
      }
    }
  }

  // ************** Chunks from a builder (D58, D61)

  // The gate decides each item against the version the chunk left its subscription at; the decided batches run in one
  // transaction with their versions. A subscription with deliveries at work takes its items in its queue, so its
  // versions are applied one batch at a time; one with a gap or a failure skips the rest of the chunk. A chunk that
  // fails is handed to the queues whole, which apply, retry and record failures one aggregate at a time (D20a).
  private def applyChunk(chunk: ApplyChunk, builder: ActorRef): Unit = {
    // One read per listener kind for the chunk's aggregates, not one per aggregate (D61).
    val leftAt = mutable.HashMap[Key, AggregateVersion]()
    chunk.items.groupBy(_.subscriptionType).foreach { case (subscriptionType, items) =>
      subscriptionsState.lastVersions(subscriberName, subscriptionType, items.map(_.aggregateId)).foreach { case (id, version) =>
        leftAt(Key(subscriptionType, id)) = version
      }
    }
    val stopped = mutable.HashSet[Key]()
    var gaps = Vector[ChunkGap]()
    var toQueues = Vector[(Key, ChunkItem)]()
    var batches = Vector[(Key, ChunkItem, Batch)]()
    chunk.items.foreach { item =>
      val key = Key(item.subscriptionType, item.aggregateId)
      if (failed.contains(key) || stopped.contains(key)) {
        () // a failure is repaired by a retry; a gap is read again by the builder
      } else if (purged.contains(key.aggregateId, System.nanoTime())) {
        () // F313: read before its organization was purged; it writes nothing, as a delivery still on its way (R17)
      } else if (queues.contains(key) && item.unreadable.isEmpty) {
        toQueues :+= key -> item
      } else {
        val applied = leftAt(key)
        SequenceGate.decide(applied, item.first, item.last, item.startsSequence) match {
          case AlreadyApplied => ()
          case Apply(from, _) if item.unreadable.isDefined =>
            // F82: a stored event that cannot be read fails its subscription, visibly, instead of stopping the build;
            // its queue, if it has one, is answered as failed too (D20a).
            giveUp(key, queueFor(key, item.aggregateType), item.aggregateType, from, item.unreadable.get, None)
            stopped += key
          case Apply(from, to) =>
            batches :+= ((key, item, Batch(item.aggregateType, applied, from, to, item.events.dropWhile(_.version < from), item.aggregateRoot, Nil, Nil)))
            leftAt(key) = to
          case Gap(from) =>
            gaps :+= ChunkGap(item.subscriptionType, item.aggregateType, item.aggregateId, from)
            stopped += key
        }
      }
    }
    val committed = batches.isEmpty || Try(runTogether(batches.map { case (key, _, batch) => workOf(key, batch) })).fold(e => {
      log.warning("Projection " + projectionName + " failed on a chunk of " + batches.size + " batches; they are applied one aggregate at a time: " + Errors.describe(e))
      metrics.count("reactivecqrs.projection.fallbacks", metricTags, 1L)
      false
    }, _ => true)
    if (committed) requestQueriesReplay() else toQueues ++= batches.map { case (key, item, _) => key -> item }
    // The builder learns how many answers to expect before the first of them.
    builder ! ChunkApplied(chunk.id, gaps, toQueues.size)
    toQueues.foreach { case (key, item) =>
      val versions = if (item.events.nonEmpty) item.events.map(_.version) else (item.first.asInt to item.last.asInt).map(AggregateVersion(_))
      enqueue(key, item.aggregateType, Pending(versions, item.events, item.aggregateRoot, builder, item.startsSequence, fromBuilder = true))
    }
  }

  // ************** Failed subscriptions (D20a)

  // Once per start: the bus of every node asks (M5), some of them again.
  private def loadFailures(): Unit = if (!failuresLoaded) {
    Try(subscriptionsState.failures(subscriberName)) match {
      case Success(stored) =>
        failuresLoaded = true
        stored.foreach(failure => failed += Key(failure.subscriptionType, failure.aggregateId) -> failure)
        if (options.retryFailuresOnStart && stored.nonEmpty) {
          log.info("Projection " + projectionName + " retries " + stored.size + " failed subscriptions")
          retryRateLimited(stored.sortBy(_.since).map(failure => Key(failure.subscriptionType, failure.aggregateId)).toVector)
        }
      case Failure(e) =>
        // F201: read again later; on a single node no bus asks again, and unread failures would block nothing visibly.
        log.error(e, "Projection " + projectionName + " could not read its failed subscriptions; it reads them again in " + options.retries.max)
        context.system.scheduler.scheduleOnce(options.retries.max, self, LoadFailures)(context.dispatcher)
    }
  }

  // Many retries at once would start and restore every owner together: one per `failureRetryInterval`.
  private def retryRateLimited(keys: Vector[Key]): Unit = {
    val wasIdle = failuresToRetry.isEmpty
    failuresToRetry = failuresToRetry ++ keys.filterNot(failuresToRetry.contains)
    if (wasIdle && failuresToRetry.nonEmpty) self ! RetryNextFailure
  }

  private def retryNextFailure(): Unit = {
    failuresToRetry.headOption.foreach { key =>
      failuresToRetry = failuresToRetry.tail
      retry(key)
      if (failuresToRetry.nonEmpty) context.system.scheduler.scheduleOnce(options.failureRetryInterval, self, RetryNextFailure)(context.dispatcher)
    }
  }

  private def retryFailures(aggregateId: AggregateId): Int = failed.keys.filter(_.aggregateId == aggregateId).toSeq.count(retry)

  // The failed version is asked again, repeatedly, like a gap; the record is cleared once a batch reaches it (afterBatch).
  // Deliveries are taken again meanwhile; the gate drops what was applied before.
  private def retry(key: Key): Boolean = failed.remove(key).exists { failure =>
    val queue = queueFor(key, failure.aggregateType)
    queue.retryOf = Some(failure)
    if (!queue.processing) drain(key, queue, gapRecheck = true)
    true
  }

  // F166: what waits in the aggregate's outbox may wait for this failure: a permanent delete is not carried out while a
  // subscription of the aggregate is failed. The owner re-publishes it now, through the bus, not at the poller's next
  // turn (up to 30 minutes). Without a bus yet (a build before it goes live), the poller does it.
  private def failureCleared(failure: SubscriptionFailure): Unit =
    eventBus.foreach(_ ! Republish(failure.aggregateType, failure.aggregateId))

  // Marks each failed version as applied, then asks once for the versions after it: there may be none, and a later
  // event of the aggregate asks for any that went missing. F201: a failure of versions that never came marks nothing:
  // those versions may not exist yet, and the next event would be taken for applied; it asks for them again instead,
  // unless asked to move past them (F304).
  private def skipFailedVersions(aggregateId: AggregateId, pastMissing: Boolean): Int = {
    endRetries(aggregateId)
    failed.keys.filter(_.aggregateId == aggregateId).toSeq.count(skipFailedVersion(_, pastMissing))
  }

  // F401: a failure that is being retried is listed, so it can be skipped as well, not only once it is given up again
  // (after `gapGiveUpAfter`, for versions the store lacks). What waits for its versions is answered as failed, as when it
  // was given up, and comes again after the skip. Not while a batch runs: it may be applying the very version.
  private def endRetries(aggregateId: AggregateId): Unit =
    queues.toSeq.filter { case (key, queue) => key.aggregateId == aggregateId && !queue.processing }.foreach { case (key, queue) =>
      queue.retryOf.foreach { failure =>
        failed += key -> failure
        queue.pending.foreach(delivery => delivery.respondTo ! MessageFailed(self, key.aggregateId, delivery.versions, failure.error, key.kind))
        queues -= key
      }
    }

  private def skipFailedVersion(key: Key, pastMissing: Boolean): Boolean = {
    val aggregateId = key.aggregateId
    val failure = failed(key)
    val waitForMissing = failure.error.startsWith(MissingVersions) && !pastMissing
    // CR-6: versions the store lacks are passed whole: every one the failure names.
    val upTo = (if (pastMissing) io.reactivecqrs.core.projection.MissingVersions.endOf(failure.error) else None).filter(_ > failure.version).getOrElse(failure.version)
    Try(subscriptionsState.localTx { session =>
      // From the version applied, which is below the one before the failure where the failure is at a squash start (F113).
      val applied = appliedVersion(key)
      if (applied < upTo && !waitForMissing) advance(key, applied, upTo)(session)
      subscriptionsState.clearFailure(subscriberName, key.subscriptionType, key.aggregateId)(session)
    }) match {
      case Success(_) =>
        log.warning("Projection " + projectionName + " skipped version " + failure.version.asInt + (if (upTo > failure.version) " to " + upTo.asInt else "") +
          " of " + failure.aggregateType.simpleName + " " + aggregateId.asLong)
        failed -= key
        // CR-6: in a build, its record of the aggregate says an operator acted.
        if (pastMissing && boundSubscriber.isDefined && failure.error.startsWith(MissingVersions)) context.parent ! BuildAggregateSkipped(aggregateId, Some(failure.aggregateType))
        val next = if (waitForMissing) failure.version else upTo.increment
        republisher.foreach(_ ! RequestRepublish(self, failure.aggregateType, failure.aggregateId, next))
        failureCleared(failure)
        true
      case Failure(e) =>
        log.error(e, "Projection " + projectionName + " could not skip version " + failure.version.asInt + " of aggregate " + aggregateId.asLong)
        false
    }
  }

  // CR-4: every subscription of the aggregate is marked applied up to `upTo`, without applying anything; its failures and
  // waiting deliveries go. Chunks and deliveries of it that come later are taken for applied.
  private def skipAggregate(aggregateId: AggregateId, aggregateType: Option[AggregateType], upTo: AggregateVersion): Any = {
    val kinds = (aggregateType.toSeq.flatMap(t => Seq(SubscriptionType.AGGREGATES -> aggregateListenersMap.contains(t),
      SubscriptionType.EVENTS -> eventListenersMap.contains(t), SubscriptionType.AGGREGATES_WITH_EVENTS -> aggregateWithEventListenersMap.contains(t))
      .collect { case (kind, true) => kind }) ++ (failed.keys ++ queues.keys).filter(_.aggregateId == aggregateId).map(_.subscriptionType)).distinct
    val failures = failed.collect { case (key, failure) if key.aggregateId == aggregateId => failure }.toSeq ++
      queues.collect { case (key, queue) if key.aggregateId == aggregateId => queue.retryOf }.flatten // F401
    Try(subscriptionsState.localTx { session =>
      kinds.foreach { kind =>
        val key = Key(kind, aggregateId)
        val applied = appliedVersion(key)
        if (applied < upTo) advance(key, applied, upTo)(session)
        subscriptionsState.clearFailure(subscriberName, kind, aggregateId)(session)
      }
    }) match {
      case Success(_) =>
        forget(Set(aggregateId))
        log.warning("Projection " + projectionName + " skipped aggregate " + aggregateId.asLong + " up to version " + upTo.asInt + " on request")
        failures.foreach(failureCleared)
        if (boundSubscriber.isDefined) {
          context.parent ! BuildAggregateSkipped(aggregateId, aggregateType)
          context.parent ! BuildRecordSkipped
        }
        AggregateSkipped(aggregateId, upTo, kinds.size)
      case Failure(e) =>
        log.error(e, "Projection " + projectionName + " could not skip aggregate " + aggregateId.asLong)
        Status.Failure(e)
    }
  }

  private def status: ProjectionStatus = {
    val failures = failed.values.toSeq ++ queues.values.flatMap(_.retryOf)
    val refused = refusedQueues
    ProjectionStatus(projectionName,
      failures.sortBy(f => (f.since, f.aggregateId.asLong)).take(100).map(f => f.copy(error = f.error.take(500))),
      queues.collect { case (key, queue) if queue.failedAttempts > 0 || queue.retryOf.isDefined => key.aggregateId }.toSeq.distinct.take(1000),
      queues.collect { case (key, queue) if queue.gapRequestedFrom.isDefined && queue.retryOf.isEmpty => key.aggregateId }.toSeq.distinct.take(1000),
      failures.size, refused.map(_._1).distinct.take(1000), databaseWait(refused))
  }

  private def refusedQueues: Seq[(AggregateId, Refused)] = queues.toSeq.flatMap { case (key, queue) => queue.refused.map(key.aggregateId -> _) }

  private def databaseWait(refused: Seq[(AggregateId, Refused)]): Option[DatabaseWait] = refused.map(_._2).minByOption(_.since).map { longest =>
    DatabaseWait(longest.kind.fold("OTHER")(_.code), longest.kind.fold("the applied versions cannot be read")(_.text), longest.error.take(500),
      longest.since, refused.map(_._1).distinct.size)
  }

  protected def receiveQuery: Receive

  // One subscription per listener, in the order of `listeners`, which is the order a build delivers the aggregate types
  // in (D96).
  private def subscriptions: Seq[(AggregateType, SubscriptionType)] = {
    validateListeners()
    listeners.collect {
      case l: AggregateListener[_] => l.aggregateType -> SubscriptionType.AGGREGATES
      case l: EventsListener[_] => l.aggregateType -> SubscriptionType.EVENTS
      case l: AggregateWithEventsListener[_] => l.aggregateType -> SubscriptionType.AGGREGATES_WITH_EVENTS
    }.distinct
  }

  // Asked by the event bus at start (D15).
  private def subscriptionRequests: Seq[SubscribeRequest] = subscriptions.map {
    case (aggregateType, SubscriptionType.AGGREGATES) => SubscribeForAggregates(aggregateType, self)
    case (aggregateType, SubscriptionType.EVENTS) => SubscribeForEvents(aggregateType, self)
    case (aggregateType, _) => SubscribeForAggregatesWithEvents(aggregateType, self)
  }

  override def postRestart(reason: Throwable): Unit = {
    // do not call preStart
  }

  // ************** Queries delay - needed if query is for document that might not been yet updated, but update is in it's way

  private var delayedQueries = List[DelayedQuery]()
  private var queriesReplayRequested = false
  private var updatesApplied = 0L // F163

  // F28: one replay of the waiting queries for a burst of applied updates, not one per update.
  private def requestQueriesReplay(): Unit = {
    updatesApplied += 1
    if (delayedQueries.nonEmpty && !queriesReplayRequested) {
      queriesReplayRequested = true
      self ! ReplayQueries
    }
  }

  private def replayQueries(): Unit = {

    if(delayedQueries.nonEmpty) {
      val now = Instant.now()

      val queries = delayedQueries
      delayedQueries = List.empty

      queries.foreach(query => {
        if (query.until.isAfter(now)) {
          query match {
            case q: SyncDelayedQuery => delayIfNotAvailable(q.respondTo, q.search, q.until)
            case q: AsyncDelayedQuery => delayIfNotAvailableAsync(q.respondTo, q.search, q.until)
            case q: AsyncDelayedQueryCustom[_] => delayIfNotAvailableAsyncCustom(q.respondTo, q.search, q.found, q.until)
          }
        } else {
          answerAtDeadline(query)
        }
      })

      scheduleNearest()
    }
  }

  // F163: a search under way when an update was applied may have missed it, and no replay was asked for its query, which
  // was not parked yet: it searches again, until its deadline, when it is answered (F234: updates may never stop).
  private def parkOrSearchAgain(query: DelayedQuery, searchedAt: Long)(searchAgain: => Unit): Unit =
    if (!query.until.isAfter(Instant.now())) answerAtDeadline(query)
    else if (searchedAt < updatesApplied) searchAgain else {
      delayedQueries ::= query
      scheduleNearest()
    }

  // F163: at its deadline a query is answered with a last search, what an update with no replay for it may have changed;
  // the custom variant answers what that search found, of its type, as on success.
  private def answerAtDeadline(query: DelayedQuery): Unit = query match {
    case q: SyncDelayedQuery => q.respondTo ! Try(q.search()).fold(Status.Failure(_), identity)
    case q: AsyncDelayedQuery => answerWith(q.respondTo, q.search)
    case q: AsyncDelayedQueryCustom[_] => answerWith(q.respondTo, q.search)
  }

  private def answerWith(respondTo: ActorRef, search: () => Future[Any]): Unit =
    started(search).onComplete {
      case Success(result) => respondTo ! result
      case Failure(e) => respondTo ! Status.Failure(e)
    }(context.system.dispatcher)


  protected def delayIfNotAvailable[T](respondTo: ActorRef, search: () => Option[T], forMaximumMillis: Int): Unit = {
    delayIfNotAvailable[T](respondTo, search, Instant.now().plusMillis(forMaximumMillis))
  }

  protected def delayIfNotAvailableAsync[T](respondTo: ActorRef, search: () => Future[Option[T]], forMaximumMillis: Int): Unit = {
    delayIfNotAvailableAsync[T](respondTo, search, Instant.now().plusMillis(forMaximumMillis))
  }

  protected def delayIfNotAvailableAsyncCustom[T](respondTo: ActorRef, search: () => Future[T], found: T => Boolean, forMaximumMillis: Int): Unit = {
    delayIfNotAvailableAsyncCustom[T](respondTo, search, found, Instant.now().plusMillis(forMaximumMillis))
  }

  // A search that fails is answered with the failure (F80): rethrowing would restart the actor.
  protected def delayIfNotAvailable[T](respondTo: ActorRef, search: () => Option[T], until: Instant): Unit = {
    Try(search()) match {
      case Success(result@Some(_)) => respondTo ! result
      case Success(None) =>
        delayedQueries ::= SyncDelayedQuery(until, respondTo, search)
        scheduleNearest()
      case Failure(ex) =>
        log.error(ex, "Query of projection " + projectionName + " failed")
        respondTo ! Status.Failure(ex)
    }
  }

  // F234: a search that throws fails its query only, also while the parked queries are searched again.
  private def started[T](search: () => Future[T]): Future[T] = try search() catch { case NonFatal(e) => Future.failed(e) }

  protected def delayIfNotAvailableAsync[T](respondTo: ActorRef, search: () => Future[Option[T]], until: Instant): Unit = {
    val searchedAt = updatesApplied
    started(search).onComplete {
      case Success(result@Some(_)) => respondTo ! result
      case Success(None) => self ! AsyncDelayedQuery(until, respondTo, search, searchedAt)
      case Failure(ex) => respondTo ! Status.Failure(ex)
    }(context.system.dispatcher)
  }

  protected def delayIfNotAvailableAsyncCustom[T](respondTo: ActorRef, search: () => Future[T], found: T => Boolean, until: Instant): Unit = {
    val searchedAt = updatesApplied
    started(search).onComplete {
      case Success(result) if found(result) => respondTo ! result
      case Success(_) => self ! AsyncDelayedQueryCustom[T](until, respondTo, search, found, searchedAt)
      case Failure(ex) => respondTo ! Status.Failure(ex)
    }(context.system.dispatcher)
  }

  private var replayQueriesScheduled: Option[Cancellable] = None

  private def scheduleNearest(): Unit = {

    replayQueriesScheduled.foreach(_.cancel())
    replayQueriesScheduled = None

    if(delayedQueries.nonEmpty) {
      val earliest = delayedQueries.minBy(_.until)

      val duration = FiniteDuration(earliest.until.toEpochMilli - Instant.now().toEpochMilli, TimeUnit.MILLISECONDS)
      replayQueriesScheduled = Some(context.system.scheduler.scheduleOnce(duration, self, ReplayQueries)(context.system.dispatcher))
    }
  }
}
