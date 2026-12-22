package io.reactivecqrs.core.aggregate

import java.time.Instant

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.eventstore.{EventStoreState, RestoreFailedAtEventException, Snapshot}
import org.slf4j.LoggerFactory

import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal
import io.reactivecqrs.core.util.Errors

/** An aggregate's version and root as read from the store; the root is null once the aggregate was deleted.
  * `fromSnapshot`: the version of the snapshot the state was read from, if one was used. `generation`: the history
  * generation the state was read at, which a snapshot of it must be written with (F119); 0 without snapshots.
  * `otherType`: the aggregate is of another type, restored anyway (`aggregate-type-check = "log"`, F352). */
case class Restored[AGGREGATE_ROOT](version: AggregateVersion, root: AGGREGATE_ROOT, fromSnapshot: Option[AggregateVersion] = None, generation: Int = 0,
                                    otherType: Boolean = false)

/** F197: the aggregate is of another type than the one restoring it (an id sent to the wrong command bus). With
  * `aggregate-type-check = "log"` it is restored anyway, and a failure of that restore is this, with the failure as its
  * cause (F352): the sender's mistake, not the aggregate's. */
class AggregateTypeMismatchException(val aggregateId: AggregateId, val storedType: String, val expectedType: String, cause: Throwable = null)
  extends IllegalStateException("Aggregate " + aggregateId.asLong + " is a " + storedType + ", not a " + expectedType +
    (if (cause == null) "" else "; restoring it as one failed"), cause)

/**
  * Reads aggregates of one type from the event store: their state at the newest version, at a version or at an
  * instant, and the events behind it. It hides how the store keeps a history: duplication chains (a duplicate starts
  * with its base's events), undone events and snapshots (D30): with a snapshot policy it starts from the aggregate's
  * snapshot when that snapshot fits the context and schema versions and lies at or before the version asked for, and
  * reads only the events after it; a missing, unfitting or unreadable snapshot means reading every event, never a
  * failure (R10). The owner restores through it, and the command bus answers historical reads with it. Synchronous: it
  * reads on the caller's thread.
  */
class AggregateRestorer[AGGREGATE_ROOT](eventStore: EventStoreState,
                                        eventHandlers: (UserId, Instant, AGGREGATE_ROOT) => PartialFunction[Any, AGGREGATE_ROOT],
                                        initialState: () => AGGREGATE_ROOT,
                                        snapshots: Option[SnapshotPolicy] = None,
                                        contextVersion: Int = 0,
                                        stateClassName: String = "",
                                        aggregateType: Option[AggregateType] = None,
                                        refuseOtherTypes: Boolean = true) {

  private val log = LoggerFactory.getLogger(classOf[AggregateRestorer[_]])
  private lazy val shape = StateShape.of(stateClassName)

  /** The aggregate at its newest version, or at `at`. A version counts only the aggregate's own events, not those of
    * the base it was duplicated from. Fails when an event cannot be read or handled, and, with `aggregateType`, when the
    * aggregate is of another type (F197). */
  def restore(aggregateId: AggregateId, at: Option[Either[AggregateVersion, Instant]] = None): Restored[AGGREGATE_ROOT] = {
    // F119: read before the history, so the state is never paired with a later generation than its own. Read for every
    // context, as owners that may share their aggregate compare it with the store's (F131, F144).
    val (stored, storedType) = eventStore.generationAndType(aggregateId)
    val otherType = for (expected <- aggregateType; actual <- storedType if actual != expected.typeName) yield (actual, expected.typeName)
    otherType.foreach { case (actual, expected) =>
      val mismatch = new AggregateTypeMismatchException(aggregateId, actual, expected)
      if (refuseOtherTypes) throw mismatch else log.error(mismatch.getMessage + "; restored anyway (reactivecqrs.aggregate-type-check = log)")
    }
    val generation = if (at.isEmpty) stored else 0
    // F352: restored anyway, its failure is the mismatch's, so the owner records nothing of the aggregate.
    try restoreRead(aggregateId, at, generation).copy(otherType = otherType.isDefined) catch {
      case NonFatal(e) if otherType.isDefined && !Errors.transient(e) =>
        throw new AggregateTypeMismatchException(aggregateId, otherType.get._1, otherType.get._2, e)
    }
  }

  private def restoreRead(aggregateId: AggregateId, at: Option[Either[AggregateVersion, Instant]], generation: Int): Restored[AGGREGATE_ROOT] = Errors.contained {
    usableSnapshot(aggregateId, at) match {
      case Some(snapshot) =>
        val (version, root) = applyAfter(aggregateId, snapshot.version, snapshot.state, at.flatMap(_.left.toOption))
        Restored(version, root, Some(snapshot.version), generation)
      case None =>
        var version = AggregateVersion.ZERO
        var root = initialState()
        // The version is the last own event's: after a squash (D47) the own events start at the squash point.
        eventStore.readAndProcessEvents[AGGREGATE_ROOT](aggregateId, at) { (userId, timestamp, event, eventAggregateId, eventVersion, noop) =>
          if (!noop) root = applied(eventAggregateId, eventVersion, event)(eventHandlers(userId, timestamp, root)(event))
          if (eventAggregateId == aggregateId) version = AggregateVersion(eventVersion)
        }
        Restored(version, root, None, generation)
    }
  }

  /** The aggregate at `version`, as `restore` reads it, but without its type or its history generation (B2): for a caller
    * that has the aggregate by its type and keeps no snapshot of what it reads, one read less per aggregate. */
  def restoreAt(aggregateId: AggregateId, version: AggregateVersion): Restored[AGGREGATE_ROOT] = restoreRead(aggregateId, Some(Left(version)), 0)

  /** D97: the aggregate at `version` from its whole history, folded as `restore` folds it without a snapshot, handing
    * each of its own events, with its stored size, to `own` as it is read: a build gets an aggregate's events and its
    * state from one read. No type or generation check: a build lists the aggregate by its type. */
  def restoreReading(aggregateId: AggregateId, version: AggregateVersion)(own: (EventInfo[AGGREGATE_ROOT], Int) => Unit): Restored[AGGREGATE_ROOT] = Errors.contained {
    var newest = AggregateVersion.ZERO
    var root = initialState()
    eventStore.readHistory[AGGREGATE_ROOT](aggregateId, version) { (event, eventAggregateId, noop, size) =>
      if (!noop) root = applied(eventAggregateId, event.version.asInt, event.event)(eventHandlers(event.userId, event.timestamp, root)(event.event))
      if (eventAggregateId == aggregateId) {
        newest = event.version
        own(event, size)
      }
    }
    Restored(newest, root, None, 0)
  }

  /** F214: `root` at `version` brought up to the newest version, by the own events after it alone: for an owner whose
    * history the store has not changed since it read it (the same generation: no undo, rewrite or squash since). */
  def caughtUp(aggregateId: AggregateId, version: AggregateVersion, root: AGGREGATE_ROOT): (AggregateVersion, AGGREGATE_ROOT) =
    applyAfter(aggregateId, version, root, None)

  // `root` at `version` with the own events after it applied, up to `upTo` or the newest.
  private def applyAfter(aggregateId: AggregateId, version: AggregateVersion, root: AGGREGATE_ROOT,
                         upTo: Option[AggregateVersion]): (AggregateVersion, AGGREGATE_ROOT) = Errors.contained {
    var (newest, state) = (version, root)
    eventStore.readAndProcessOwnEvents[AGGREGATE_ROOT](aggregateId, version, upTo) { (userId, timestamp, event, eventVersion, noop) =>
      if (!noop) state = applied(aggregateId, eventVersion, event)(eventHandlers(userId, timestamp, state)(event))
      newest = AggregateVersion(eventVersion)
    }
    (newest, state)
  }

  // CR-4: a handler that throws names the event it failed at, so the failure can be recorded with it.
  private def applied(eventAggregateId: AggregateId, version: Int, event: Any)(handled: => AGGREGATE_ROOT): AGGREGATE_ROOT =
    try Errors.contained(handled) catch {
      case NonFatal(e) => throw new RestoreFailedAtEventException(eventAggregateId, version, event.getClass.getName, None, unreadable = false, e)
    }

  // Reads at an instant do not use snapshots: a snapshot does not record when its version was reached.
  private def usableSnapshot(aggregateId: AggregateId, at: Option[Either[AggregateVersion, Instant]]): Option[Snapshot[AGGREGATE_ROOT]] = snapshots match {
    case Some(policy) if at.forall(_.isLeft) =>
      Try(Errors.contained(eventStore.readSnapshot[AGGREGATE_ROOT](aggregateId, stateClassName))) match { // F396
        case Success(Some(Success(snapshot))) =>
          // F196, F197: of this state class, as it is now: one of another shape or class read as zeros, falses and nulls.
          Some(snapshot).filter(s => s.contextVersion == contextVersion && s.schemaVersion == policy.schemaVersion &&
            s.shape == shape && at.forall(_.left.forall(s.version <= _)))
        case Success(Some(Failure(e))) =>
          log.warn("The snapshot of aggregate " + aggregateId.asLong + " cannot be read; reading all of its events instead", Errors.redacted(e))
          None
        case Success(None) => None
        case Failure(e) =>
          log.warn("Reading the snapshot of aggregate " + aggregateId.asLong + " failed; reading all of its events instead", Errors.redacted(e))
          None
      }
    case _ => None
  }

  /** Stores the aggregate's state at `version` as its snapshot, if the context takes snapshots and the history is still
    * at `generation`, the one the state was read at (F119). A failure is logged and changes nothing else: the aggregate
    * is then restored from an older snapshot or from its events. */
  def writeSnapshot(aggregateId: AggregateId, version: AggregateVersion, root: AGGREGATE_ROOT, generation: Int): Boolean = snapshots.exists { policy =>
    Try(Errors.contained(eventStore.writeSnapshot(aggregateId, Snapshot(version, contextVersion, policy.schemaVersion, root, shape), stateClassName, generation))) match {
      case Success(_) => true
      case Failure(e) =>
        log.warn("Writing the snapshot of aggregate " + aggregateId.asLong + " at version " + version.asInt + " failed", Errors.redacted(e))
        false
    }
  }

  /**
    * The context's squash event to replace the aggregate's own events up to `version` (D47), checked (D85): the event
    * handlers apply it to the initial state as a restore will, by `userId` (for a detach, by the user of the event it
    * replaces) at the time of the event it replaces, and the result must equal the aggregate's state at `version`,
    * unless the event is a `SquashMayChangeState`. `state`: that state when the caller has it; otherwise it is restored.
    * Left: why the event cannot be used.
    */
  def squashEvent(aggregateId: AggregateId, version: AggregateVersion, policy: SquashPolicy[AGGREGATE_ROOT], userId: Option[UserId],
                  state: Option[AGGREGATE_ROOT] = None): Either[String, FirstEvent[AGGREGATE_ROOT]] = for {
    replaced <- eventStore.readEventsRange[AGGREGATE_ROOT](aggregateId, version, version).headOption.toRight("no event at version " + version.asInt)
    expected <- Option(state.getOrElse(restore(aggregateId, Some(Left(version))).root)).toRight("the aggregate is deleted at version " + version.asInt)
    event <- Try(policy.toEvent(expected)).toEither.left.map(e => "making the squash event failed: " + Errors.describe(e))
    restored <- Try(eventHandlers(userId.getOrElse(replaced.userId), replaced.timestamp, initialState())(event)).toEither
      .left.map(e => "the event handlers fail on the squash event " + event.getClass.getSimpleName + ": " + Errors.describe(e))
    _ <- Either.cond(restored == expected || event.isInstanceOf[SquashMayChangeState], (),
      "the squash event " + event.getClass.getSimpleName + " does not give back the state it replaces (D85); a user or a time the " +
        "state keeps must be in the event, and its handler must take them from it, not from its parameters (F155)")
  } yield event

  /** For each duplicate, the checked squash event of its state at version 1 that detaches it (D50, F76); Left: why the
    * first one that cannot be detached cannot. */
  def detachEvents(duplicates: Seq[AggregateId], policy: SquashPolicy[AGGREGATE_ROOT]): Either[String, Seq[(AggregateId, FirstEvent[AGGREGATE_ROOT])]] =
    duplicates.foldLeft[Either[String, Vector[(AggregateId, FirstEvent[AGGREGATE_ROOT])]]](Right(Vector.empty)) { (detached, duplicate) =>
      for {
        done <- detached
        event <- squashEvent(duplicate, AggregateVersion(1), policy, None).left.map("duplicate " + duplicate.asLong + ": " + _)
      } yield done :+ (duplicate -> event)
    }

  /** Every event of the aggregate up to its newest version or `at`, its base's included, undone ones too, in order,
    * with their metadata envelopes (D32). */
  def events(aggregateId: AggregateId, at: Option[Either[AggregateVersion, Instant]] = None): List[EventInfo[AGGREGATE_ROOT]] = {
    var events = List[EventInfo[AGGREGATE_ROOT]]()
    eventStore.readAndProcessEventsWithMetadata[AGGREGATE_ROOT](aggregateId, at)((event, _, _) => events ::= event)
    events.reverse
  }

  /** The aggregate's own events of the given classes, for a history rewrite: a duplicate's base keeps its events, so its
    * versions are not the duplicate's, and a rewrite of the duplicate must not reach them. */
  def eventsOfClasses(aggregateId: AggregateId, classNames: Set[String]): List[EventWithVersion[AGGREGATE_ROOT]] = {
    var events = List[EventWithVersion[AGGREGATE_ROOT]]()
    eventStore.readAndProcessEvents[AGGREGATE_ROOT](aggregateId, None) { (_, _, event, eventAggregateId, eventVersion, _) =>
      if (eventAggregateId == aggregateId && classNames.contains(event.getClass.getName)) events ::= EventWithVersion(AggregateVersion(eventVersion), event)
    }
    events.reverse
  }
}
