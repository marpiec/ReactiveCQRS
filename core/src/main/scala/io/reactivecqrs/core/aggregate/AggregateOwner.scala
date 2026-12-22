package io.reactivecqrs.core.aggregate

import java.time.Instant
import java.time.temporal.ChronoUnit

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, CommandId, UserId}
import io.reactivecqrs.core.cluster.Members
import io.reactivecqrs.core.commandhandler.{AggregateCommandBusActor, Idempotency, IdempotencyKeyRefused, IdempotencyKeyTakenException}
import io.reactivecqrs.core.delivery.{CannotRestore, NothingToRepublish, RepublishOutbox, RepublishRange}
import io.reactivecqrs.core.eventbus.EventsBusActor.{PublishEvents, PublishEventsAck}
import io.reactivecqrs.core.eventstore.{EventStoreState, HistoryChangedException, NewEvents, RestoreFailureSeen, RestoreFailureSource}
import io.reactivecqrs.core.metrics.ReactiveMetrics
import io.reactivecqrs.core.util.{Backoff, MyActorLogging, RandomUtil}
import org.apache.pekko.actor.{Actor, ActorRef, Cancellable}
import org.apache.pekko.cluster.sharding.ShardRegion
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout
import org.postgresql.util.PSQLException

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.reflect.{ClassTag, classTag}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}
import io.reactivecqrs.core.util.Errors

/** The messages of an aggregate's owner; the command bus sends them, hosts do not. */
object AggregateOwner {

  /** A command for the owner's aggregate, with the id the command bus gave it and the caller to answer. `fresh`: the
    * aggregate id was just taken from the id pool, so an owner that starts with this command has nothing to restore. */
  case class CommandEnvelope(respondTo: ActorRef, commandId: CommandId, command: Any, fresh: Boolean = false)

  /** A message for the owner of a sharded aggregate (D43), as the command bus sends it to the type's shard region: the
    * aggregate is the entity. */
  case class ToOwner(aggregateId: AggregateId, message: Any)

  /** The aggregate at its current version: `Success(Aggregate)`, or `Failure` when it cannot be restored. */
  case class GetState(respondTo: ActorRef)
  /** The aggregate as soon as it reaches `version`; `Failure(AggregateInIncorrectVersionException)` when it does not
    * within `maxMillis` (F81). */
  case class GetStateMinVersion(respondTo: ActorRef, version: AggregateVersion, maxMillis: Int)

  /** From whoever keeps the messages that arrive for this owner while it stops (the command bus, or the shard of a
    * sharded owner, whose hand-off and passivation message it is): it finishes the commands it started and stops (D43,
    * D72). */
  case object StopOwner
  /** As `StopOwner`, when the store changed under this owner (a permanent delete, a detach, a squash or a rewrite of
    * its base): its state may no longer be what the history gives, so it writes no snapshot of it. */
  case object StopOwnerStale
  /** To the command bus: this owner asks to be stopped, after a failed restore (D11). */
  case object OwnerPassivate

  /** From the command bus to a sharded owner, through its region: only the shard can keep what arrives while the owner
    * stops, so the owner asks it to (`Passivate`) and stops on its `StopOwner`. `stale` as for `StopOwnerStale`. */
  case class PassivateOwner(stale: Boolean)
  /** To the node's command bus: a sharded owner runs on this node, so the acknowledgements of its publications can
    * reach it there without waking it when it does not run. */
  case class OwnerStarted(aggregateId: AggregateId)

  /** A squash request (D47) and the caller to answer with a `SquashResponse`. */
  case class Squash(respondTo: ActorRef, request: SquashAggregate)
  /** A complete rewrite of the aggregate's history (D76) and the caller to answer with a `RewriteResponse`. */
  case class Rewrite(respondTo: ActorRef, request: RewriteEverywhere)
  /** D77: a materialization of this ephemeral aggregate and the caller to answer with a `MaterializeResponse`. */
  case class MaterializeOwner(respondTo: ActorRef, request: Materialize)
  /** D77, to the ephemeral command bus: the aggregate is stored for good under a new id; the bus drops it. */
  case class EphemeralMaterialized(aggregateId: AggregateId)
  private case class MaterializeAnswer(answer: Any)
  private case object MaterializeAgain
  /** F208: a materialization's request, sent again with its key until the persistent bus answers it, and its callers. */
  private case class Materializing(request: StoreFirstEvent[_], callers: Vector[ActorRef], attempt: Int)
  private val materializeRetries = Backoff(1.second, 30.seconds, Int.MaxValue)
  /** To the command bus: the histories of these aggregates changed under their owners (a squash or a rewrite of their
    * base, a detach, D85): the owners, if running, stop without a snapshot, and new ones read the histories again. */
  case class HistoryChanged(aggregateIds: Seq[AggregateId])

  /** D37: a concurrent command is run again on the latest state after a conflict, at most 10 times, waiting 10 ms
    * doubling to 500 ms, jittered so that competing commands spread out. */
  val defaultConcurrentRetries: Backoff = Backoff(10.millis, 500.millis, maxAttempts = 10, jitter = true)
}

/** What every owner of one aggregate type shares; the command bus of the owner's node builds it once from the type's
  * context. Acknowledgements of publications go to `commandBus`, which outlives the owners (F91), and so do history
  * changes for the owners of other aggregates. */
class OwnerSettings[AGGREGATE_ROOT: ClassTag](context: AggregateContext[AGGREGATE_ROOT],
                                              val eventStore: EventStoreState,
                                              val idempotency: Idempotency,
                                              val eventsBus: ActorRef,
                                              val commandBus: ActorRef,
                                              val failedRestoreRetryAfter: FiniteDuration,
                                              val maxRepublishEvents: Int = 1000,
                                              val maxRepublishBytes: Long = 16L * 1024 * 1024,
                                              val concurrentRetries: Backoff = AggregateOwner.defaultConcurrentRetries,
                                              val materializeTo: Option[ActorRef] = None,
                                              val ephemeralStart: String = "",
                                              val refuseOtherTypes: Boolean = true) {
  /** The type's key. */
  val aggregateType: AggregateType = context.aggregateType
  /** The context's command handlers. */
  val commandHandlers: AGGREGATE_ROOT => PartialFunction[Any, GenericCommandResult[Any]] = context.commandHandlers
  /** The context's handlers of history-rewriting commands. */
  val rewriteHistoryCommandHandlers: (Iterable[EventWithVersion[AGGREGATE_ROOT]], AGGREGATE_ROOT) => PartialFunction[Any, GenericCommandResult[Any]] =
    context.rewriteHistoryCommandHandlers
  /** The context's event handlers. */
  val eventHandlers: (UserId, Instant, AGGREGATE_ROOT) => PartialFunction[Any, AGGREGATE_ROOT] = context.eventHandlers
  /** The state before the first event. */
  val initialState: () => AGGREGATE_ROOT = () => context.initialAggregateRoot
  /** How long a command may take. */
  val commandTimeout: FiniteDuration = context.commandTimeout
  /** The context's snapshot policy. */
  val snapshots: Option[SnapshotPolicy] = context.snapshots
  /** How the owners run commands. */
  val commandProcessing: CommandProcessing = context.commandProcessing
  /** The context's squash policy. */
  val squash: Option[SquashPolicy[AGGREGATE_ROOT]] = context.squash
  /** D76: what a history change does to the type's events and to their envelopes. */
  val historyChanges: HistoryChange => PartialFunction[Event[AGGREGATE_ROOT], Event[AGGREGATE_ROOT]] = context.historyChanges
  /** D76: what a history change does to the envelopes of the type's events. */
  val metadataChanges: HistoryChange => PartialFunction[EventMetadata, EventMetadata] = context.metadataChanges
  /** Whether the type's owners are sharded (D43). */
  val sharded: Boolean = context.placement.isInstanceOf[Placement.Sharded]
  /** Why one of these events may not be written yet: its class is newer than a node of the cluster (D67). */
  def notWrittenYet(events: Seq[Any]): Option[String] = events.view.flatMap(context.notWrittenYet).headOption
  /** The context's writer of rows of its own (R12), if it mixes in `WithOutboxWriter`; none for ephemeral aggregates,
    * whose events are in memory, outside any transaction (F256). */
  val outboxWriter: Option[OutboxWriter[AGGREGATE_ROOT]] = context match {
    case withWriter: WithOutboxWriter[AGGREGATE_ROOT @unchecked] if materializeTo.isEmpty => Some(withWriter.outboxWriter)
    case _ => None
  }
  /** Restores the type's aggregates from the store. */
  val restorer = new AggregateRestorer[AGGREGATE_ROOT](eventStore, eventHandlers, initialState, snapshots, context.version,
    classTag[AGGREGATE_ROOT].runtimeClass.getName, Some(context.aggregateType), refuseOtherTypes)
}

/**
  * The one actor of an aggregate (AR1): it restores the aggregate, runs its commands, persists and publishes their
  * events, re-publishes on request, and answers queries. A command handler runs as a `Future` on the state the owner
  * has when the command arrives; its events are persisted only if no other command changed the aggregate meanwhile,
  * otherwise a `ConcurrentCommand` runs again on the new state and any other command gets a conflict (D37). A command
  * that does not finish within the context's timeout is answered with an error and never persisted afterwards (R5).
  *
  * `id`: the aggregate of a local owner; a sharded one (D43) is the shard's entity, named after its aggregate.
  * See docs/design/M3-aggregates.md and docs/design/M5-cluster.md.
  */
class AggregateOwner[AGGREGATE_ROOT](settings: OwnerSettings[AGGREGATE_ROOT], id: Option[AggregateId] = None)
  extends Actor with MyActorLogging {

  import AggregateOwner._
  import settings._
  import context.dispatcher
  // F27: the owner runs on the blocking dispatcher; command handlers are the application's code and run on their own, so
  // one that holds its thread stalls only the commands (F127).
  private val handlersContext: ExecutionContext = context.system.dispatchers.lookup("reactivecqrs.handler-dispatcher")

  private val aggregateId: AggregateId = id.getOrElse(AggregateId(self.path.name.toLong))
  private val members = Members(context.system)
  private val metrics = ReactiveMetrics(context.system) // R19
  private val typeTag = Map("type" -> aggregateType.simpleName)

  private var version: AggregateVersion = AggregateVersion.ZERO
  private var root: AGGREGATE_ROOT = initialState()
  // The version of the aggregate's stored snapshot, as far as this owner knows (D30).
  private var snapshotVersion: AggregateVersion = AggregateVersion.ZERO
  // The history generation the state was read at, which a snapshot of it is written with (F119); 0 for a new aggregate.
  private var generation: Int = 0

  /** A command of this owner, from its arrival until it is answered. `started`: it is under way (checked, its handler
    * running, or waiting to run again); in serial mode a command waits in `queued` until it may start. */
  private case class Pending(envelope: CommandEnvelope, timeout: Cancellable, attempt: Int, baseVersion: AggregateVersion, running: Boolean, started: Boolean,
                             arrived: Long, baseGeneration: Int = 0)
  private val pending = mutable.LinkedHashMap[Long, Pending]() // by command id, oldest first
  private val queued = mutable.Queue[Long]() // serial mode (R8): commands that have not started, oldest first
  private var startingQueued = false
  // F99: concurrent commands that conflicted with a commit of this owner run again at once, one at a time, oldest first,
  // and new ones wait behind them while any wait: no other writer is involved, so a back-off would spread nothing.
  // `rerunning`: the one whose turn it is.
  private val contended = mutable.Queue[Long]()
  private var rerunning: Option[Long] = None
  private var runningContended = false
  private var restoreFailure: Option[AggregateRestoreFailedException] = None
  // F290: a write whose outcome is not known, with the store out of reach after it: the state may be behind it.
  private var maybeBehind = false
  // F382: until when such a write may still be stored after a look-up that did not find it: PostgreSQL may finish a commit
  // whose connection was lost.
  private var undecidedUntil = Option.empty[Long]
  private def undecided: Boolean = {
    if (undecidedUntil.exists(_ - System.nanoTime() <= 0)) undecidedUntil = None
    undecidedUntil.isDefined
  }

  private case class HandlerFinished(commandId: CommandId, result: Try[CustomCommandResult[Any]])
  private case class CommandTimedOut(commandId: CommandId)
  private case class RunAgain(commandId: CommandId)
  private case object MinVersionDeadline
  private case object AskToStop

  private case class MinVersionQuery(respondTo: ActorRef, version: AggregateVersion, deadline: Long)
  private val MaxMinVersionQueries = 1000
  private val MaxMinVersionWait = 5.minutes
  private var minVersionQueries = Vector[MinVersionQuery]()
  private var minVersionTimer: Option[Cancellable] = None

  // The last version of the outbox part being re-published (RepublishOutbox): the next part follows its ack.
  private var outboxRepublishedUpTo: Option[AggregateVersion] = None

  private var stopping = false
  // The store changed under this owner: its state must not become a snapshot.
  private var stale = false
  // D77: a materialization under way; commands are rejected until its outcome is known (F208).
  private var materializing: Option[Materializing] = None

  override def preStart(): Unit = if (sharded) commandBus ! OwnerStarted(aggregateId)

  override def postStop(): Unit = minVersionTimer.foreach(_.cancel())

  override def receive: Receive = unrestored

  // State is restored with the first message, so a failing restore can be answered (F10). An unexpected failure later
  // forgets the state, which the next message restores again. Nothing needs restoring for a fresh aggregate, nor for an
  // owner started only to be stopped.
  private def unrestored: Receive = {
    case envelope: CommandEnvelope if envelope.fresh =>
      context.become(restored)
      restored(envelope)
    case StopOwner | StopOwnerStale if pending.isEmpty && minVersionQueries.isEmpty => context.stop(self)
    case PassivateOwner(isStale) =>
      stale ||= isStale
      askToStop()
    case message =>
      restore() match {
        case None =>
          context.become(restored)
          restored.applyOrElse(message, unhandled)
        case Some(failure) =>
          failedRestore(failure).applyOrElse(message, unhandled)
      }
  }

  /** Reads the aggregate from the store, first or again. On failure the owner answers every request with it and asks
    * the command bus to stop it after `failedRestoreRetryAfter`, so a later request restores in a new owner (D11). */
  private def restore(): Option[AggregateRestoreFailedException] = {
    val started = System.nanoTime()
    Try(restorer.restore(aggregateId)) match {
      case Success(restored) =>
        metrics.metrics.time("reactivecqrs.restore", typeTag + ("from" -> (if (restored.fromSnapshot.isDefined) "snapshot" else "events")),
          System.nanoTime() - started)
        version = restored.version
        root = restored.root
        snapshotVersion = restored.fromSnapshot.getOrElse(AggregateVersion.ZERO)
        generation = restored.generation
        restoreFailure = None
        // F352: one of another type restored anyway says nothing of the aggregate either: its own record stays.
        if (!restored.otherType) recorded(eventStore.clearRestoreFailure(aggregateId, RestoreFailureSource.Owner))
        None
      case Failure(e) =>
        val failure = new AggregateRestoreFailedException(aggregateId, aggregateType, Errors.redacted(e))
        // CR-4: the aggregate's failure is recorded, so an operator finds it; one asked of the wrong type's bus (F197),
        // or a database that cannot be reached, says nothing of the aggregate.
        var seenBefore = false
        if (!e.isInstanceOf[AggregateTypeMismatchException] && !Errors.transient(e)) recorded {
          if (eventStore.recordRestoreFailure(RestoreFailureSeen.of(aggregateId, aggregateType, RestoreFailureSource.Owner, e)))
            log.warning("Aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " cannot be restored; it is recorded " +
              "(restoreFailures): " + Errors.describe(e))
          else seenBefore = true
        }
        // F358: an aggregate that cannot be restored is tried again by a new owner every `failedRestoreRetryAfter` while it
        // is asked for. The whole exception is logged when the failure is first recorded; after that one line says it
        // failed again, as recorded.
        if (seenBefore) log.warning("Restoring aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " failed again, as recorded " +
          "(restoreFailures): " + Errors.describe(e) + "; retry after " + failedRestoreRetryAfter)
        else log.error(e, "Restoring aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " failed, retry after " + failedRestoreRetryAfter)
        restoreFailure = Some(failure)
        context.become(failedRestore(failure))
        context.system.scheduler.scheduleOnce(failedRestoreRetryAfter, self, AskToStop)
        Some(failure)
    }
  }

  private def failedRestore(failure: AggregateRestoreFailedException): Receive = {
    case envelope: CommandEnvelope => finishWithError(envelope, failure)
    case HandlerFinished(commandId, _) => pendingFailed(commandId, failure)
    case RunAgain(commandId) => pendingFailed(commandId, failure)
    case CommandTimedOut(commandId) => timedOut(commandId)
    case GetState(respondTo) => respondTo ! Failure(failure)
    case GetStateMinVersion(respondTo, _, _) => respondTo ! Failure(failure)
    case Squash(respondTo, request) => respondTo ! SquashRefused(request.id, "the aggregate cannot be restored: " + Errors.message(failure))
    // F245: erasure must reach an aggregate that cannot be read; the rewrite needs the store only, not the state.
    case Rewrite(respondTo, request) => respondTo ! rewriteHistory(request)
    case MaterializeOwner(respondTo, request) => respondTo ! MaterializeRefused(request.id, "the aggregate cannot be restored: " + Errors.message(failure))
    case MaterializeAnswer(answer) => materializeAnswered(answer)
    case MinVersionDeadline => answerExpiredMinVersionQueries()
    case AskToStop | PassivateOwner(_) => askToStop()
    case StopOwner | StopOwnerStale => stopNow(withSnapshot = false)
    // CR-4: a subscriber asking for versions is told why they do not come, instead of waiting for a gap's give-up. An
    // aggregate an operator removed meanwhile (chapter 18) is restored as gone: one key lookup tells. A code fix needs a
    // new owner, which the passivation after `failedRestoreRetryAfter` gives.
    case range @ RepublishRange(_, _, subscriber) =>
      if (Try(eventStore.storedVersion(aggregateId)).toOption.contains(None) && restore().isEmpty) {
        context.become(restored)
        restored(range)
      } else subscriber ! CannotRestore(aggregateId, Option(failure.getCause).flatMap(c => Option(Errors.message(c))).getOrElse(Errors.message(failure)))
    case _ => () // nothing to publish without a state
  }

  // CR-4: a record that cannot be written is logged; the owner goes on.
  private def recorded(work: => Unit): Unit = try work catch {
    case NonFatal(e) => log.warning("The record of aggregate " + aggregateId.asLong + "'s restore could not be written: " + Errors.describe(e))
  }

  // Asks whoever keeps the messages that arrive while this owner stops, its shard or the command bus, to stop it.
  private def askToStop(): Unit = context.parent ! (if (sharded) ShardRegion.Passivate(StopOwner) else OwnerPassivate)

  private lazy val restored: Receive = guarded {
    case envelope: CommandEnvelope => start(envelope)
    case HandlerFinished(commandId, result) => handlerFinished(commandId, result)
    case RunAgain(commandId) => pending.get(commandId.asLong).foreach(command => if (waitsItsTurn(command)) contended.enqueue(commandId.asLong) else attempt(command))
    case CommandTimedOut(commandId) => timedOut(commandId)
    case GetState(respondTo) => respondTo ! caughtUp().fold[Try[Aggregate[AGGREGATE_ROOT]]](Success(aggregate))(Failure(_))
    case GetStateMinVersion(respondTo, minVersion, maxMillis) => minVersionQuery(respondTo, minVersion, maxMillis)
    case MinVersionDeadline => answerExpiredMinVersionQueries()
    case PublishEventsAck(_, versions, _) => delivered(versions)
    case RepublishOutbox(_) =>
      if (caughtUp().isEmpty) eventStore.oldestVersionToPublish(aggregateId).foreach(from => outboxRepublishedUpTo = republish(from, None))
    case RepublishRange(_, from, subscriber) => if (caughtUp().isEmpty) {
      // F201: a subscriber asking beyond the aggregate's version is told so, instead of waiting for versions that do not exist.
      if (from > version) subscriber ! NothingToRepublish(aggregateId, version) else republish(from, Some(subscriber))
    }
    case Squash(respondTo, request) =>
      respondTo ! caughtUp().fold(squashHistory(request))(failure => SquashRefused(request.id, "the aggregate cannot be restored: " + Errors.message(failure)))
    case Rewrite(respondTo, request) => respondTo ! rewriteHistory(request) // it reads the state again after it
    case MaterializeOwner(respondTo, request) => materialize(respondTo, request)
    case MaterializeAnswer(answer) => materializeAnswered(answer)
    case MaterializeAgain => materializing.foreach(sendMaterialize)
    case StopOwner =>
      stopping = true
      stopIfDone()
    case StopOwnerStale =>
      stopping = true
      stale = true
      stopIfDone()
    case PassivateOwner(isStale) =>
      stale ||= isStale
      askToStop()
    case AskToStop => () // left from a failed restore that was followed by a successful one
  }

  // AR7: a message the owner fails on does not restart it, which would lose its pending callers. The state may be
  // inconsistent after an unexpected failure, so it is restored again from the store with the next message.
  private def guarded(handler: Receive): Receive = {
    case message if handler.isDefinedAt(message) =>
      try handler(message) catch {
        case NonFatal(e) =>
          log.error(e, "Owner of aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " failed on " +
            message.getClass.getSimpleName + "; its state is read again from the store")
          context.become(unrestored)
      }
  }

  private def aggregate: Aggregate[AGGREGATE_ROOT] =
    Aggregate[AGGREGATE_ROOT](aggregateId, version, if (version == AggregateVersion.ZERO) None else Option(root))

  // F131: the owners of a `Local` aggregate on other nodes write it without this one. Before it answers what must be
  // current (the state, a version asked for, a re-publication, a squash), the owner compares the stored version and
  // history generation with its own, one key lookup, and catches up when they differ: by the events after its version
  // when only they are new (F214), else by a restore. A sharded owner is the aggregate's only one, and so is the owner on
  // a node that is alone: they ask only when told a newer version exists (`always`, F213), and after a write whose
  // outcome is not known (F290). A lookup that fails fails the request asking, and the state stays (F231).
  private def caughtUp(always: Boolean = false): Option[AggregateRestoreFailedException] =
    if (!always && !maybeBehind && (sharded || members.alone)) None
    else Try(eventStore.storedVersion(aggregateId).getOrElse((AggregateVersion.ZERO, 0))) match {
      case Failure(e) =>
        log.warning("Reading the stored version of aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " failed: " + Errors.describe(e))
        Some(new AggregateRestoreFailedException(aggregateId, aggregateType, Errors.redacted(e)))
      case Success(stored) if stored == ((version, generation)) =>
        maybeBehind = undecided
        None
      case Success((storedVersion, storedGeneration)) =>
        maybeBehind = undecided // it catches up now, or fails and stops
        // The same generation: no undo, rewrite or state-changing squash since (a plain squash event gives the state
        // it replaces, so applying it on the owner's state is right).
        val incremental = if (storedGeneration != generation || storedVersion <= version || version == AggregateVersion.ZERO) None
          else Try(restorer.caughtUp(aggregateId, version, root)).toOption.filter(_._1 == storedVersion)
        incremental.foreach { case (newest, state) => version = newest; root = state }
        (if (incremental.isDefined) None else restore()) match {
          case None =>
            answerReachedMinVersionQueries()
            None
          case failure => failure
        }
    }

  // ************** Commands

  // The timeout counts from the command's arrival, also while it waits in the serial queue (R5).
  private def start(envelope: CommandEnvelope): Unit = commandProcessing match {
    case _ if materializing.isDefined => // D77: the state is being stored as it is
      envelope.respondTo ! CommandRejected(aggregateId, "the aggregate is being materialized")
      measured(envelope, "CommandRejected", 0L)
    case CommandProcessing.Serial(maxQueue, OverflowPolicy.Reject) if queued.size >= maxQueue =>
      log.warning("Command " + envelope.command.getClass.getSimpleName + " for aggregate " + aggregateId.asLong + " of type " +
        aggregateType.simpleName + " rejected: " + maxQueue + " commands wait already")
      envelope.respondTo ! CommandRejected(aggregateId, s"$maxQueue commands of the aggregate wait already")
      measured(envelope, "CommandRejected", 0L)
    case processing =>
      val timeout = context.system.scheduler.scheduleOnce(commandTimeout, self, CommandTimedOut(envelope.commandId))
      val command = Pending(envelope, timeout, attempt = 1, version, running = false, started = false, arrived = System.nanoTime())
      pending += envelope.commandId.asLong -> command
      processing match {
        case CommandProcessing.Concurrent => begin(command)
        case _: CommandProcessing.Serial =>
          queued.enqueue(envelope.commandId.asLong)
          startQueued()
      }
  }

  // Serial mode: the oldest queued command starts once no command is under way. A command answered at once (a stored
  // response, a version mismatch) lets the next one start in the same loop, without recursion.
  private def startQueued(): Unit = if (!startingQueued) {
    startingQueued = true
    try {
      while (queued.nonEmpty && !pending.valuesIterator.exists(_.started)) {
        pending.get(queued.dequeue()).foreach(begin) // one that timed out while waiting is gone
      }
    } finally startingQueued = false
  }

  private def begin(command: Pending): Unit = {
    val started = command.copy(started = true)
    pending += command.envelope.commandId.asLong -> started
    restoreFailure match {
      case Some(failure) => finishWithError(command.envelope, failure)
      case None if waitsItsTurn(started) => contended.enqueue(command.envelope.commandId.asLong)
      case None => attempt(started) // the idempotency check runs now, also for a command that waited (D31)
    }
  }

  private def waitsItsTurn(command: Pending): Boolean =
    runsAgainOnConflict(command.envelope.command) && (rerunning.isDefined || contended.nonEmpty)

  // F99: the oldest waiting command runs once no other has its turn. One answered at once (a stored response) lets the
  // next one run in the same loop, without recursion.
  private def runContended(): Unit = if (!runningContended) {
    runningContended = true
    try {
      while (rerunning.isEmpty && contended.nonEmpty) {
        val id = contended.dequeue()
        pending.get(id).foreach { command =>
          rerunning = Some(id)
          attempt(command)
        }
      }
    } finally runningContended = false
  }

  // A command left: answered, or waiting out a back-off. If it had its turn, the next waiting one runs.
  private def leftItsTurn(commandId: Long): Unit = {
    contended.dequeueFirst(_ == commandId)
    if (rerunning.contains(commandId)) rerunning = None
    runContended()
  }

  // A copy of an idempotent command that was applied already is answered with the stored response (D12). A command
  // expecting a version above the owner's means another writer moved the aggregate on: it is reloaded first (F19). An
  // owner that may share its aggregate catches up first too (F145): another node's change may have kept the version
  // (a rewrite of its base, a squash that changes the state), and the command must not run on the state of before.
  private def attempt(command: Pending): Unit = if (pastDeadline(command)) timedOut(command.envelope.commandId) else {
    val envelope = command.envelope
    // F252: a key the store cannot keep fails the command before it runs, not when its response is stored.
    idempotency.keyRefusal(envelope.command).map(Failure(_)).getOrElse(Try(idempotency.storedResponse(envelope.command))) match {
      case Failure(refused: IdempotencyKeyRefused) => finish(envelope.commandId, FailureResponse(List(refused.getMessage)))
      case Failure(e) => finishWithError(envelope, e)
      case Success(Some(stored)) => finish(envelope.commandId, stored)
      case Success(None) =>
        val expected = expectedVersion(envelope.command)
        val reloadFailure = caughtUp(always = expected.exists(_ > version))
        reloadFailure match {
          case Some(failure) => pendingFailed(envelope.commandId, failure)
          case None => expected match {
            case Some(e) if e != version =>
              conflict(command, AggregateConcurrentModificationError(aggregateId, aggregateType, e, version))
            case _ => runHandler(command)
          }
        }
    }
  }

  private def runHandler(command: Pending): Unit = {
    val envelope = command.envelope
    pending += envelope.commandId.asLong -> command.copy(baseVersion = version, baseGeneration = generation, running = true)
    // The handler runs on another thread: it gets immutable values only, never this actor's fields.
    val state: Either[String, AGGREGATE_ROOT] =
      if (envelope.command.isInstanceOf[FirstCommand[_, _]]) Right(initialState())
      else if (version == AggregateVersion.ZERO) Left("Aggregate " + aggregateId.asLong + " does not exist")
      else Option(root).toRight("Aggregate " + aggregateId.asLong + " is already deleted")
    // A rewrite gets the events it rewrites, read now, on the state the handler sees.
    val rewritten = rewrittenClasses(envelope.command).map(classes => restorer.eventsOfClasses(aggregateId, classes))
    Future {
      val current = state.fold(missing => throw new IllegalStateException(missing), identity)
      val result = Errors.contained {
        rewritten match {
          case Some(events) => rewriteHistoryCommandHandlers(events, current)(envelope.command)
          case None => envelope.command match {
            case store: StoreFirstEvent[_] => CommandSuccess(store.event.asInstanceOf[Event[AGGREGATE_ROOT]]) // D77: as given
            case other => commandHandlers(current)(other)
          }
        }
      }
      result match {
        case done: CustomCommandResult[_] => Future.successful(done)
        case AsyncCommandResult(future) => future
      }
    }(handlersContext).flatten.onComplete(result => self ! HandlerFinished(envelope.commandId, result))(handlersContext)
  }

  private def handlerFinished(commandId: CommandId, result: Try[CustomCommandResult[Any]]): Unit = {
    pending.get(commandId.asLong).filter(_.running).foreach { command => // a command that timed out is gone
      result match {
        case Success(failure: CommandFailure[_, _]) => finish(commandId, failure.response)
        case Success(success: CommandSuccess[_, _]) =>
          val s = success.asInstanceOf[CommandSuccess[AGGREGATE_ROOT, AnyRef]]
          persistOrAnswer(command, s.events, Nil, s.responseInfo)
        case Success(rewrite: RewriteCommandSuccess[_, _]) =>
          val s = rewrite.asInstanceOf[RewriteCommandSuccess[AGGREGATE_ROOT, AnyRef]]
          persistOrAnswer(command, s.events, s.eventsRewritten, s.responseInfo)
        case Failure(e: AggregateInIncorrectVersionException) =>
          conflict(command, AggregateConcurrentModificationError(aggregateId, e.aggregateType, e.requestedVersion, e.currentVersion))
        case Failure(e) => finishWithError(command.envelope, e)
      }
    }
  }

  // R9: a command without events writes nothing and changes nothing. D38: a new aggregate belongs to an organization,
  // the space of its first event (0 for the platform); one without a space could be neither purged nor moved with it.
  private def persistOrAnswer(command: Pending, events: Seq[Event[AGGREGATE_ROOT]], rewritten: Iterable[EventWithVersion[AGGREGATE_ROOT]], info: AnyRef): Unit = {
    if (events.isEmpty && rewritten.isEmpty) {
      finish(command.envelope.commandId, successResponse(command.baseVersion, info))
    } else if (command.baseVersion != version || command.baseGeneration != generation) {
      // F195: a rewrite, an undo or a squash that changes the state may keep the version: the handler ran on the state of
      // before, and its events could carry an erased value back. It runs again on the new state, as after a commit.
      ownConflict(command, AggregateConcurrentModificationError(aggregateId, aggregateType, command.baseVersion, version))
    } else if (version == AggregateVersion.ZERO && events.headOption.exists(_.isInstanceOf[FirstEvent[_]]) && events.head.asInstanceOf[FirstEvent[_]].spaceId.asLong < 0) {
      finish(command.envelope.commandId, FailureResponse(List("A new aggregate needs a space: " + events.head.getClass.getSimpleName +
        " gives " + events.head.asInstanceOf[FirstEvent[_]].spaceId + "; use SpaceId(0) for the platform")))
    } else notWrittenYet(events) match {
      case Some(reason) => finish(command.envelope.commandId, CommandRejected(aggregateId, reason)) // D67: may be sent again later
      case None => persist(command, events, rewritten, info)
    }
  }

  // The event handlers run once, on a copy, before the commit (F25); undo and duplication events, and rewrites, read
  // the state from the store after it instead. Every failure is thrown inside the transaction, so nothing of the
  // command is stored (F68), and every outcome answers the command (AR3).
  // F229: a command is never persisted, nor read for, after its timeout: its timer's message may wait in the mailbox
  // behind other commands' database work, and its caller has been told, or will be, that it was not applied.
  private def pastDeadline(command: Pending): Boolean = System.nanoTime() - command.arrived >= commandTimeout.toNanos

  private def persist(command: Pending, events: Seq[Event[AGGREGATE_ROOT]], rewritten: Iterable[EventWithVersion[AGGREGATE_ROOT]], info: AnyRef): Unit =
    if (pastDeadline(command)) timedOut(command.envelope.commandId) else {
    val envelope = command.envelope
    val userId = userIdOf(envelope.command)
    val timestamp = Instant.now.truncatedTo(ChronoUnit.MICROS) // what PostgreSQL keeps, so a restore reads the same (F7)
    val readAfterCommit = rewritten.nonEmpty || events.exists(e => e.isInstanceOf[UndoEvent[_]] || e.isInstanceOf[DuplicationEvent[_]])
    nextRoot(userId, timestamp, events, readAfterCommit) match {
      case Left((e, event)) =>
        val error = EventHandlingError(event.getClass.getSimpleName, RandomUtil.generateRandomString(16), envelope.commandId)
        log.error(e, "Error handling event " + event.getClass.getSimpleName + ", errorId: [" + error.errorId + "]")
        finish(envelope.commandId, error)
      case Right(newRoot) =>
        val response = successResponse(version.incrementBy(events.size), info)
        val metadata = metadataOf(envelope.command)
        var connected = false
        val outcome = Try(Errors.contained { // F395: an event nested too deep to be written
          eventStore.localTx { implicit session =>
            connected = true
            // F195: both refuse when the stored history changed since the state the handler saw, on another node too. A
            // rewrite checks and locks the aggregate first, and raises the generation itself: its events are not checked again.
            if (rewritten.nonEmpty) eventStore.overwriteEvents(aggregateId, rewritten, Some((command.baseVersion, command.baseGeneration)))
            // F146: a rewrite may add no event; then it is stored alone and the version stays.
            val persisted = if (events.isEmpty) Seq.empty else eventStore.persist(aggregateId,
              NewEvents(userId, version, timestamp, events, metadata, if (rewritten.isEmpty) Some(command.baseGeneration) else None)).get
            val stored = persisted.map(e => EventInfo(e.version, e.event, userId, timestamp, metadata))
            if (idempotency.isIdempotent(envelope.command)) idempotency.record(envelope.command, response, aggregateId)
            // R12, D33: after the idempotency record, so a copy whose key is taken rolls back before writing anything.
            if (stored.nonEmpty) outboxWriter.foreach(_.write(aggregateId, stored.last.version, stored))
            (stored, persisted.map(_.size))
          }
        })
        outcome match {
          case Success((published, sizes)) =>
            metrics.metrics.count("reactivecqrs.events.stored", typeTag, published.size)
            metrics.metrics.count("reactivecqrs.events.stored.bytes", typeTag, sizes.map(_.toLong).sum)
            if (readAfterCommit) {
              // A rewrite changed what the history gives to the duplicates too: their owners read it again.
              if (rewritten.nonEmpty) historyChangedForDuplicates()
              // If the state cannot be read, nothing is published now: the outbox poller has it re-published later.
              if (restore().isEmpty) {
                if (published.nonEmpty) publish(published, sizes)
                snapshotIfDue(command.baseVersion)
              }
            } else {
              root = newRoot
              version = published.last.version
              // The store took it at this owner's version, so nothing was stored without it, and a write whose outcome was
              // not known, of the same version, can be stored no more.
              undecidedUntil = None
              maybeBehind = false
              publish(published, sizes)
              snapshotIfDue(command.baseVersion)
            }
            finish(envelope.commandId, response)
          case Failure(_: IdempotencyKeyTakenException) =>
            // A copy of this idempotent command was applied first: its stored response is the answer.
            Try(idempotency.storedResponse(envelope.command)).toOption.flatten match {
              case Some(stored) => finish(envelope.commandId, stored)
              case None => finishWithError(envelope, new IllegalStateException("Idempotency key taken but no stored response found"))
            }
          case Failure(e) if movedOnWithoutThisOwner(e) =>
            // The store moved on without this owner (another writer): it catches up, so a retry sees the real state
            // (F19), by the new events when only they are new (F290).
            log.info("Aggregate " + aggregateId.asLong + " moved on without its owner: " + Errors.message(e))
            maybeBehind = true // until it caught up: a look-up that fails must not leave the old state for the current one (F378)
            caughtUp(always = true) match {
              case None => conflict(command, AggregateConcurrentModificationError(aggregateId, aggregateType, command.baseVersion, version))
              case Some(failure) => pendingFailed(envelope.commandId, failure)
            }
          case Failure(e) if Errors.transient(e) && connected =>
            // F253: the connection failed around the commit, so whether the events are stored is not known: the caller is
            // told so, not "nothing stored", and the owner catches up with the store, now or before it next answers (the
            // outbox publishes what was stored). A command that got no connection stored nothing (F290).
            val error = commandHandlingError(envelope)
            log.error(e, "Persisting the events of " + envelope.command.getClass.getSimpleName + " lost the database; whether they are stored " +
              "is not known, errorId: [" + error.errorId + "]")
            maybeBehind = true
            undecidedUntil = Some(System.nanoTime() + commandTimeout.toNanos)
            caughtUp()
            finish(envelope.commandId, error)
          case Failure(e) =>
            // F265: a rewrite may come without new events.
            val named = (events ++ rewritten.map(_.event)).headOption.map(_.getClass.getSimpleName).getOrElse(envelope.command.getClass.getSimpleName)
            val error = EventHandlingError(named, RandomUtil.generateRandomString(16), envelope.commandId)
            log.error(e, "Error persisting events, errorId: [" + error.errorId + "]")
            finish(envelope.commandId, error)
        }
    }
  }

  // Another writer committed first; or, for a first event, created the aggregate first under the id the command chose
  // (two owners of it at once: on two nodes of a `Local` type, or in a hand-over, D43). The table's only unique key is
  // its primary key, whose name a database made by an older version may not share.
  // F195: or its history changed under this owner, which a store without the procedures says with an exception.
  private def movedOnWithoutThisOwner(e: Throwable): Boolean = e match {
    case _: HistoryChangedException => true
    case e: PSQLException => e.getLocalizedMessage.contains("Concurrent aggregate modification exception") ||
      e.getSQLState == "23505" && Option(e.getServerErrorMessage).exists(_.getTable == "aggregates")
    case _ => false
  }

  private def nextRoot(userId: UserId, timestamp: Instant, events: Seq[Event[AGGREGATE_ROOT]], readAfterCommit: Boolean): Either[(Exception, Event[AGGREGATE_ROOT]), AGGREGATE_ROOT] = {
    if (events.exists(_.isInstanceOf[DuplicationEvent[_]])) {
      Right(root) // a duplicate has no state of its own before its first event; it is read after the commit
    } else {
      events.foldLeft[Either[(Exception, Event[AGGREGATE_ROOT]), AGGREGATE_ROOT]](Right(root)) {
        // F148: restores skip undo events, and the state after an undo is read from the store, so handlers need none.
        case (Right(state), _: UndoEvent[_]) => Right(state)
        case (Right(state), event) =>
          try Right(Errors.contained(eventHandlers(userId, timestamp, state)(event))) catch {
            case e: Exception => Left((e, event))
          }
        case (failed, _) => failed
      }
    }
  }

  // A conflict for an idempotent command usually means a copy of it won the race: that copy's stored response is
  // the answer (D12). Otherwise a concurrent command runs again on the latest state (D37), any other gets the error.
  private def conflict(command: Pending, error: AggregateConcurrentModificationError): Unit = {
    val envelope = command.envelope
    Try(idempotency.storedResponse(envelope.command)).toOption.flatten match {
      case Some(stored) => finish(envelope.commandId, stored)
      case None if runsAgainOnConflict(envelope.command) && !concurrentRetries.exhausted(command.attempt) =>
        pending += envelope.commandId.asLong -> command.copy(attempt = command.attempt + 1, running = false)
        context.system.scheduler.scheduleOnce(concurrentRetries.delay(command.attempt + 1), self, RunAgain(envelope.commandId))
        leftItsTurn(envelope.commandId.asLong)
      case None => finish(envelope.commandId, error)
    }
  }

  // F99: another command of this owner committed while this one's handler ran. A concurrent command waits its turn and
  // runs again on the newer state; waiting is not an attempt, so the limit never fails a command that only waited.
  private def ownConflict(command: Pending, error: AggregateConcurrentModificationError): Unit = {
    val envelope = command.envelope
    if (!runsAgainOnConflict(envelope.command)) conflict(command, error)
    else Try(idempotency.storedResponse(envelope.command)).toOption.flatten match {
      case Some(stored) => finish(envelope.commandId, stored)
      case None =>
        val id = envelope.commandId.asLong
        pending += id -> command.copy(running = false)
        if (rerunning.contains(id)) {
          rerunning = None
          contended.prepend(id) // a command of another kind committed during its turn: it keeps its place
        } else contended.enqueue(id)
        runContended()
    }
  }

  private def timedOut(commandId: CommandId): Unit = pending.remove(commandId.asLong).foreach { command =>
    queued.dequeueFirst(_ == commandId.asLong)
    val error = commandHandlingError(command.envelope)
    log.warning("Command " + command.envelope.command.getClass.getSimpleName + " timed out after " + commandTimeout +
      " and is not applied, errorId: [" + error.errorId + "]")
    command.envelope.respondTo ! error
    measured(command.envelope, "Timeout", System.nanoTime() - command.arrived)
    startQueued()
    leftItsTurn(commandId.asLong)
    stopIfDone()
  }

  private def finish(commandId: CommandId, response: CustomCommandResponse[_]): Unit = pending.remove(commandId.asLong).foreach { command =>
    command.timeout.cancel()
    command.envelope.respondTo ! response
    measured(command.envelope, response.getClass.getSimpleName, System.nanoTime() - command.arrived)
    startQueued()
    leftItsTurn(commandId.asLong)
    stopIfDone()
  }

  // R19: how long a command took from its arrival here to its answer, by its class and the answer's.
  private def measured(envelope: CommandEnvelope, outcome: String, nanos: Long): Unit =
    metrics.metrics.time("reactivecqrs.command", typeTag + ("command" -> envelope.command.getClass.getSimpleName) + ("outcome" -> outcome), nanos)

  /** An error for the caller; its id is written to the log with the cause, so both can be matched. */
  private def finishWithError(envelope: CommandEnvelope, cause: Throwable): Unit = {
    val error = commandHandlingError(envelope)
    cause match {
      // F358: the restore's own line has the exception; a command refused for it adds one line, not the exception again.
      case failed: AggregateRestoreFailedException =>
        log.warning("Command " + envelope.command.getClass.getSimpleName + " refused, errorId: [" + error.errorId + "]: " + Errors.message(failed))
      case _ => log.error(cause, "Error handling command " + envelope.command.getClass.getSimpleName + ", errorId: [" + error.errorId + "]")
    }
    if (pending.contains(envelope.commandId.asLong)) finish(envelope.commandId, error) else envelope.respondTo ! error
  }

  private def pendingFailed(commandId: CommandId, failure: Throwable): Unit =
    pending.get(commandId.asLong).foreach(command => finishWithError(command.envelope, failure))

  private def commandHandlingError(envelope: CommandEnvelope): CommandHandlingError =
    CommandHandlingError(envelope.command.getClass.getSimpleName, RandomUtil.generateRandomString(16), envelope.commandId)

  private def successResponse(newVersion: AggregateVersion, info: AnyRef): CustomCommandResponse[_] = info match {
    case _: io.reactivecqrs.api.NoInfo => SuccessResponse(aggregateId, newVersion)
    case _ => CustomSuccessResponse(aggregateId, newVersion, info)
  }

  private def expectedVersion(command: Any): Option[AggregateVersion] = command match {
    case _: FirstCommand[_, _] => Some(AggregateVersion.ZERO)
    case c: Command[_, _] => Some(c.expectedVersion)
    case c: RewriteHistoryCommand[_, _] => Some(c.expectedVersion)
    case _ => None // concurrent kinds run on the current version
  }

  private def runsAgainOnConflict(command: Any): Boolean =
    command.isInstanceOf[ConcurrentCommand[_, _]] || command.isInstanceOf[RewriteHistoryConcurrentCommand[_, _]]

  private def rewrittenClasses(command: Any): Option[Set[String]] = command match {
    case c: RewriteHistoryCommand[_, _] => Some(c.eventsTypes.map(_.getName))
    case c: RewriteHistoryConcurrentCommand[_, _] => Some(c.eventsTypes.map(_.getName))
    case _ => None
  }

  // D32: the envelope a command gives its events, if it gives one.
  private def metadataOf(command: Any): Option[EventMetadata] = command match {
    case withMetadata: WithMetadata => Some(withMetadata.metadata)
    case _ => None
  }

  private def userIdOf(command: Any): UserId = command match {
    case c: FirstCommand[_, _] => c.userId
    case c: Command[_, _] => c.userId
    case c: ConcurrentCommand[_, _] => c.userId
    case c: RewriteHistoryCommand[_, _] => c.userId
    case c: RewriteHistoryConcurrentCommand[_, _] => c.userId
    case other => throw new IllegalArgumentException("Not a command: " + other.getClass.getName) // the bus sends only commands
  }

  // ************** Stopping

  // F208: a passivation waits for a materialization's outcome too, so the aggregate does not take commands again before
  // it is known; a stop because the aggregate is dropped (stale) does not.
  private def stopIfDone(): Unit = if (stopping && pending.isEmpty && (stale || materializing.isEmpty)) stopNow(withSnapshot = !stale)

  private def stopNow(withSnapshot: Boolean): Unit = {
    if (withSnapshot && snapshots.exists(_.onPassivation) && version > snapshotVersion) writeSnapshot()
    queued.clear()
    contended.clear()
    rerunning = None
    pending.values.toList.foreach(command => finishWithError(command.envelope, new IllegalStateException("The aggregate's owner stopped")))
    minVersionQueries.foreach(q => q.respondTo ! Failure(new AggregateInIncorrectVersionException(aggregateId, aggregateType, version, q.version)))
    minVersionQueries = Vector.empty
    context.stop(self)
  }

  // ************** Squash (D47–D52)

  // On this owner's thread, between commands: the version and the state stay as they are, so commands in flight are not
  // affected. The squash event is the context's, made from the state at `upTo` and checked against it (D85); the
  // duplicates that read this aggregate below `upTo` are detached first, each with a checked squash event of its own
  // state at version 1 (D50). A squash event that may change the state changes what the history gives: this owner reads
  // its state again, and the command bus stops the owners of every duplicate that reads it (or was detached with such an
  // event), so that new ones read theirs again.
  private def squashHistory(request: SquashAggregate): SquashResponse = squash match {
    case None => SquashRefused(aggregateId, "squash is not enabled for " + aggregateType.simpleName)
    case Some(_) if request.upTo <= AggregateVersion.ZERO || request.upTo > version =>
      SquashRefused(aggregateId, "version " + request.upTo.asInt + " is not between 1 and " + version.asInt)
    case Some(policy) =>
      val upTo = request.upTo
      // The blocker is checked first, before the states to squash are restored; the store checks it again.
      Try(for {
        _ <- eventStore.squashBlocker(aggregateId, upTo).toLeft(())
        event <- restorer.squashEvent(aggregateId, upTo, policy, Some(request.userId), if (upTo == version) Some(root) else None)
        _ <- notWrittenYet(Seq(event)).toLeft(()) // D67, as for a command's events
        changesState = event.isInstanceOf[SquashMayChangeState]
        // Every duplicate reads the new squash event, or is detached: with an event that changes the state, all change.
        reading = if (changesState) eventStore.duplicatesReading(aggregateId, None) else Nil
        detach <- restorer.detachEvents(eventStore.duplicatesReading(aggregateId, Some(upTo)), policy)
        _ <- notWrittenYet(detach.map(_._2)).toLeft(())
        _ <- eventStore.squash(aggregateId, upTo, event, request.userId, request.metadata, detach, policy.keep.map(_.getName)) // R11
      } yield (changesState, reading, detach)) match {
        case Success(Right((changesState, reading, detach))) =>
          log.info("Aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " squashed up to version " + upTo.asInt +
            (if (detach.isEmpty) "" else ", detaching " + detach.map(_._1.asLong).mkString(", ")))
          val changed = (reading ++ detach.collect { case (duplicate, _: SquashMayChangeState) => duplicate }).distinct
          if (changed.nonEmpty) commandBus ! HistoryChanged(changed)
          if (changesState) restore()
          else if (snapshotVersion <= upTo) snapshotVersion = AggregateVersion.ZERO
          AggregateSquashed(aggregateId, upTo)
        case Success(Left(reason)) => SquashRefused(aggregateId, reason)
        case Failure(e) =>
          log.error(e, "Squashing aggregate " + aggregateId.asLong + " up to version " + upTo.asInt + " failed")
          SquashRefused(aggregateId, "the squash failed: " + Errors.describe(e))
      }
  }

  // ************** Materialization (D77)

  // An ephemeral aggregate becomes a persistent one: its state's squash event, checked as a squash checks it (D85), is
  // stored by the persistent command bus as the first event of a new aggregate, idempotently under this aggregate's id and
  // its bus's start (F209), so that a retry after a late answer stores nothing twice. Commands are rejected until the
  // outcome is known, so the state stored is the state the caller saw (F208); commands under way refuse it.
  private def materialize(respondTo: ActorRef, request: Materialize): Unit = (materializeTo, squash) match {
    case (None, _) => respondTo ! MaterializeRefused(aggregateId, "not an ephemeral aggregate")
    case (_, None) => respondTo ! MaterializeRefused(aggregateId, "squash is not enabled for " + aggregateType.simpleName +
      ", so its state has no event to be stored as")
    case _ if materializing.isDefined => // the same state is being stored: this caller hears the outcome too
      materializing = materializing.map(under => under.copy(callers = under.callers :+ respondTo))
    case _ if pending.nonEmpty =>
      respondTo ! MaterializeRefused(aggregateId, "commands are under way on it; send it again")
    case (Some(_), Some(policy)) =>
      restorer.squashEvent(aggregateId, version, policy, Some(request.userId), Some(root)) match {
        case Left(reason) => respondTo ! MaterializeRefused(aggregateId, reason)
        case Right(event) =>
          val under = Materializing(StoreFirstEvent[AGGREGATE_ROOT](request.userId, event, Some(MaterializationKey(aggregateId, ephemeralStart))),
            Vector(respondTo), attempt = 1)
          materializing = Some(under)
          sendMaterialize(under)
      }
  }

  private def sendMaterialize(under: Materializing): Unit = {
    implicit val timeout: Timeout = Timeout(commandTimeout)
    (materializeTo.get ? AggregateCommandBusActor.StoreMaterialized(under.request)).recover { case e => e }(handlersContext).foreach(answer => self ! MaterializeAnswer(answer))(handlersContext)
  }

  private def materializeAnswered(answer: Any): Unit = materializing.foreach { under =>
    answer match {
      case SuccessResponse(persistentId, _) =>
        materializing = None
        log.info("Ephemeral aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " materialized as " + persistentId.asLong)
        commandBus ! EphemeralMaterialized(aggregateId)
        under.callers.foreach(_ ! Materialized(aggregateId, persistentId))
      case e: Throwable =>
        // F208: the request may still be stored, late. The aggregate stays as it is, taking no commands, and the same
        // request goes again until the persistent bus answers it: stored, or refused.
        val next = materializeRetries.delay(under.attempt + 1)
        log.warning("Materializing ephemeral aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + ": no answer (attempt " +
          under.attempt + "), sent again in " + next + ": " + Errors.describe(e))
        under.callers.foreach(_ ! MaterializeRefused(aggregateId, "the persistent command bus did not answer: " + Errors.describe(e) +
          "; the outcome is not known yet, the aggregate takes no commands until it is, and Materialize gets it"))
        materializing = Some(under.copy(callers = Vector.empty, attempt = under.attempt + 1))
        context.system.scheduler.scheduleOnce(next, self, MaterializeAgain)
      case other =>
        materializing = None
        under.callers.foreach(_ ! MaterializeRefused(aggregateId, "the persistent command bus answered " + other))
    }
    stopIfDone()
  }

  // ************** Complete rewrite (D76)

  // On this owner's thread, between commands, as a squash: the version stays and nothing is published. The change reaches
  // the aggregate's own stored and archived events (not its bases', nor its copies': the host follows those with
  // `HistoryRewriter`); then this owner, and the owners of the duplicates that read its events, read their states again.
  private def rewriteHistory(request: RewriteEverywhere): RewriteResponse = {
    val (events, envelopes) = (historyChanges(request.change), metadataChanges(request.change))
    def alter(event: Event[AGGREGATE_ROOT], metadata: Option[EventMetadata]): (Event[AGGREGATE_ROOT], Option[EventMetadata]) =
      (events.applyOrElse(event, identity[Event[AGGREGATE_ROOT]]), metadata.map(m => envelopes.applyOrElse(m, identity[EventMetadata])))
    Try(Errors.contained(eventStore.localTx { implicit session =>
      eventStore.rewriteEverywhere[AGGREGATE_ROOT](aggregateId, request.userId, request.change, alter).map { count =>
        outboxWriter.foreach(_.rewrite(aggregateId, request.change)) // the host's rows, in the same transaction
        count
      }
    })) match {
      case Success(Right(count)) =>
        val changed = count.events + count.archived > 0
        if (changed) log.info("Aggregate " + aggregateId.asLong + " of type " + aggregateType.simpleName + " rewritten by " + request.change.getClass.getSimpleName +
          ": " + count.events + " events (" + count.unreadable + " unreadable), " + count.archived + " archived, fields " + count.fields.toSeq.sorted.mkString(", "))
        // F194: the duplicates are told every time, so a run again repairs a notice a failure lost; and this owner reads
        // its state again (also when only a base it reads was rewritten, and after a failed restore).
        historyChangedForDuplicates()
        if (restore().isEmpty) context.become(restored)
        HistoryRewritten(aggregateId, count.events, count.archived, count.fields, count.unreadable)
      case Success(Left(reason)) => RewriteRefused(aggregateId, reason)
      case Failure(e) =>
        log.error(e, "Rewriting aggregate " + aggregateId.asLong + " failed")
        RewriteRefused(aggregateId, "the rewrite failed: " + Errors.describe(e))
    }
  }

  // The duplicates' owners hold states made from the history of before; the command bus stops them without a snapshot.
  private def historyChangedForDuplicates(): Unit = Try(eventStore.duplicatesReading(aggregateId, None)) match {
    case Success(duplicates) => if (duplicates.nonEmpty) commandBus ! HistoryChanged(duplicates)
    case Failure(e) => log.error(e, "Reading the duplicates of aggregate " + aggregateId.asLong + " failed; their owners keep the states of before")
  }

  // ************** Snapshots (D30)

  // Every `every` events, written right after the commit that reaches the next multiple, on this owner's thread: the
  // owner also runs every undo and rewrite of its aggregate, so a write cannot race the deletes they make.
  private def snapshotIfDue(previous: AggregateVersion): Unit = snapshots.foreach { policy =>
    if (version.asInt / policy.every > previous.asInt / policy.every) writeSnapshot()
  }

  private def writeSnapshot(): Unit =
    if (!stale && version > AggregateVersion.ZERO && root != null && restorer.writeSnapshot(aggregateId, version, root, generation)) snapshotVersion = version

  // ************** Queries for a version not reached yet (F81)

  // F251: at most `MaxMinVersionQueries` wait, each at most `MaxMinVersionWait`.
  private def minVersionQuery(respondTo: ActorRef, minVersion: AggregateVersion, maxMillis: Int): Unit = {
    val failure = if (version < minVersion) caughtUp() else None
    if (failure.isDefined) {
      respondTo ! Failure(failure.get)
    } else if (version >= minVersion) {
      respondTo ! Success(aggregate)
    } else if (minVersionQueries.size >= MaxMinVersionQueries) {
      respondTo ! Failure(new AggregateInIncorrectVersionException(aggregateId, aggregateType, version, minVersion))
    } else {
      val waits = math.min(math.max(maxMillis, 0).toLong, MaxMinVersionWait.toMillis)
      minVersionQueries :+= MinVersionQuery(respondTo, minVersion, System.nanoTime() + waits * 1000000L)
      scheduleMinVersionDeadline()
    }
  }

  private def answerReachedMinVersionQueries(): Unit = if (minVersionQueries.nonEmpty) {
    val (reached, waiting) = minVersionQueries.partition(_.version <= version)
    reached.foreach(_.respondTo ! Success(aggregate))
    minVersionQueries = waiting
    scheduleMinVersionDeadline()
  }

  // F131: another node's owner may have written the version asked for; the store says so before the queries fail.
  private def answerExpiredMinVersionQueries(): Unit = {
    if (restoreFailure.isEmpty && minVersionQueries.exists(_.deadline <= System.nanoTime())) caughtUp()
    val now = System.nanoTime()
    val (expired, waiting) = minVersionQueries.partition(_.deadline <= now)
    expired.foreach(q => q.respondTo ! Failure(new AggregateInIncorrectVersionException(aggregateId, aggregateType, version, q.version)))
    minVersionQueries = waiting
    scheduleMinVersionDeadline()
  }

  private def scheduleMinVersionDeadline(): Unit = {
    minVersionTimer.foreach(_.cancel())
    minVersionTimer = minVersionQueries.map(_.deadline).minOption.map { deadline =>
      context.system.scheduler.scheduleOnce(math.max(deadline - System.nanoTime(), 0L).nanos, self, MinVersionDeadline)
    }
  }

  // ************** Publication (D8, D20c)

  // The acknowledgement goes to the command bus of this node, which outlives this owner: delivered rows are
  // deleted even when the owner is stopped (or, later, passivated) before the subscribers caught up (F91). The events'
  // stored sizes go with them, for the bus's window (F93, F126).
  private def publish(events: Seq[EventInfo[AGGREGATE_ROOT]], sizes: Seq[Int]): Unit = {
    eventsBus.tell(PublishEvents(aggregateType, events, aggregateId, Option(root), sizes = sizes), commandBus)
    answerReachedMinVersionQueries()
  }

  // Re-publishes `from` up to the current version with the current state, so a subscriber that receives state ends with
  // a consistent range; subscribers drop what they applied before (D8, D20c). A long range goes in parts of at most
  // `maxRepublishEvents` and `maxRepublishBytes` (F126), so a subscriber far behind never gets the whole history in one
  // message: one to many subscribers continues when the bus acks the part, a subscriber filling its gap asks for the
  // next part. The parts before the last carry the current state too. Returns the last version sent.
  private def republish(from: AggregateVersion, onlyTo: Option[ActorRef]): Option[AggregateVersion] = {
    // D51: nothing below the squash point exists any more; a range from below it starts at the squash event, and says
    // so, so a subscriber that never saw the squash point starts there (F98).
    val squashed = if (from <= version) eventStore.squashedVersion(aggregateId) else None
    val start = squashed.filter(_ > from).getOrElse(from)
    if (start <= version) {
      val to = AggregateVersion(math.min(version.asInt.toLong, start.asInt.toLong + maxRepublishEvents - 1).toInt)
      val part = eventStore.readPart[AGGREGATE_ROOT](aggregateId, start, to, maxRepublishBytes)
      if (part.nonEmpty) {
        eventsBus.tell(PublishEvents(aggregateType, part.map(_._1), aggregateId, Option(root), onlyTo, startsAtSquash = squashed.contains(start),
          sizes = part.map(_._2)), commandBus)
        Some(part.last._1.version)
      } else None
    } else None
  }

  // The command bus deleted the rows of these acknowledged versions and passes the ack on: when it ends the outbox part
  // being re-published, the next part follows.
  private def delivered(versions: Seq[AggregateVersion]): Unit = {
    outboxRepublishedUpTo.filter(versions.contains).foreach { end =>
      outboxRepublishedUpTo = if (end < version) republish(end.increment, None) else None
    }
  }
}
