package io.reactivecqrs.core.operations

import java.time.Instant

import io.reactivecqrs.api.AggregateVersion
import io.reactivecqrs.api.id.AggregateId

/** How much a problem needs of an operator (O2). `order`: the most urgent first. */
sealed abstract class Severity(val order: Int)
object Severity {
  /** It stays until someone acts. */
  case object NeedsOperator extends Severity(0)
  /** What failed is tried again by itself; it ends without anyone once its cause does. */
  case object RetriesItself extends Severity(1)
  /** Nothing waits for it. */
  case object Information extends Severity(2)
}

/** What an operator can do about a problem; the host has the commands. */
sealed trait ProblemAction
object ProblemAction {
  /** Try what failed again now: `RetryFailedSubscription`, `RetryAllFailedSubscriptions`, `RetryOnlineJobs`. */
  case object Retry extends ProblemAction
  /** Go past versions the store does not have, and keep the rest of the aggregate: `SkipFailedVersion` with `pastMissing`. */
  case object SkipGap extends ProblemAction
  /** Leave the aggregate out of the read model: `SkipAggregate`, or `SkipFailedVersion`. */
  case object Skip extends ProblemAction
  /** Build the read model again: `RebuildProjection`. */
  case object Rebuild extends ProblemAction
  /** Start the node, or the application, again. */
  case object RestartNode extends ProblemAction
  /** Look at the database: whether it runs, can be reached, has space, and which session holds a lock. */
  case object CheckDatabase extends ProblemAction
  /** The application's developers have to look: its code or its configuration is the cause. */
  case object CallSupport extends ProblemAction
}

/** The kinds of problems (O2). `name` is stable: a host's guide has an entry for each, found by it. `actions`: what can
  * be done, the usual first. */
sealed abstract class ProblemCode(val name: String, val severity: Severity, val actions: ProblemAction*) {
  override def toString: String = name
}

object ProblemCode {
  import ProblemAction._
  import Severity._

  /** Versions of the aggregate are missing from the store: every read model stops there. */
  case object RecordHasAGap extends ProblemCode("RECORD_HAS_A_GAP", NeedsOperator, SkipGap, Retry)
  /** A read model fails on the aggregate, or it cannot be restored for it. */
  case object RecordFails extends ProblemCode("RECORD_FAILS", NeedsOperator, Retry, Skip, CallSupport)
  /** More aggregates fail than an answer lists. */
  case object MoreRecords extends ProblemCode("MORE_RECORDS", NeedsOperator)
  /** An aggregate cannot be restored, so commands and queries on it fail; it stops no read model. */
  case object RecordNotRestored extends ProblemCode("RECORD_NOT_RESTORED", Information, CallSupport)

  /** The database refuses work: the codes of `DatabaseFailure`. */
  case object DatabaseNoConnection extends ProblemCode("DATABASE_NO_CONNECTION", RetriesItself, CheckDatabase)
  case object DatabaseNoSpace extends ProblemCode("DATABASE_NO_SPACE", NeedsOperator, CheckDatabase)
  case object DatabaseReadOnly extends ProblemCode("DATABASE_READ_ONLY", NeedsOperator, CheckDatabase)
  case object DatabaseNoResources extends ProblemCode("DATABASE_NO_RESOURCES", RetriesItself, CheckDatabase)
  case object DatabaseTimeout extends ProblemCode("DATABASE_TIMEOUT", RetriesItself, CheckDatabase)
  /** A session holds a lock that others wait for. */
  case object DatabaseLock extends ProblemCode("DATABASE_LOCK", RetriesItself, CheckDatabase)
  case object DatabaseConflict extends ProblemCode("DATABASE_CONFLICT", RetriesItself, CheckDatabase)
  /** What a read model applied cannot be read, for a reason that is none of these. */
  case object DatabaseOther extends ProblemCode("DATABASE_OTHER", RetriesItself, CheckDatabase, CallSupport)

  /** A read model does not start, so it answers no query. */
  case object ReadModelDown extends ProblemCode("READ_MODEL_DOWN", NeedsOperator, CallSupport, RestartNode)
  /** A build fails for a reason of the application's own; it is tried again. */
  case object BuildFails extends ProblemCode("BUILD_FAILS", NeedsOperator, CallSupport)
  /** The read model that serves may show what was deleted for good, until it is built again. */
  case object ReadModelNeedsRebuild extends ProblemCode("READ_MODEL_NEEDS_REBUILD", NeedsOperator, Rebuild)
  /** A build neither moved for a while, nor failed, nor waits for a lock. */
  case object BuildStandsStill extends ProblemCode("BUILD_STANDS_STILL", RetriesItself, CheckDatabase, CallSupport)
  /** A build waits until the event bus of a node confirms its subscriptions. */
  case object BuildWaitsForBus extends ProblemCode("BUILD_WAITS_FOR_BUS", RetriesItself, RestartNode)
  /** Builds are held until the store is ready for them, or for the host's own reason. */
  case object BuildHeld extends ProblemCode("BUILD_HELD", Information)
  /** The application gave no context of an aggregate type the read model needs. */
  case object BuildLacksContext extends ProblemCode("BUILD_LACKS_CONTEXT", NeedsOperator, CallSupport)
  /** Another process changed the projections' registry. */
  case object RegistryChanged extends ProblemCode("REGISTRY_CHANGED", NeedsOperator, RestartNode)
  /** A targeted rebuild of a part of a read model fails; it is tried again. */
  case object PartRebuildFails extends ProblemCode("PART_REBUILD_FAILS", RetriesItself, CallSupport)
  /** The build that serves takes what it missed; it is not up to date before. */
  case object ReadModelCatchesUp extends ProblemCode("READ_MODEL_CATCHES_UP", Information)
  /** Tables that no build needs could not be dropped; the drop is tried again. */
  case object TablesNotDropped extends ProblemCode("TABLES_NOT_DROPPED", Information, CheckDatabase)
  /** Tables named after a read model's that nothing shows to be its own. */
  case object TablesOfNoOne extends ProblemCode("TABLES_OF_NO_ONE", Information, CallSupport)

  /** A subscriber stopped or never answered: its events wait in the outbox. */
  case object SubscriberStopped extends ProblemCode("SUBSCRIBER_STOPPED", NeedsOperator, RestartNode, CallSupport)
  /** A subscriber takes events slower than they come. */
  case object SubscriberBehind extends ProblemCode("SUBSCRIBER_BEHIND", Information)
  /** Events are not delivered though they were published again and again. */
  case object EventsUndelivered extends ProblemCode("EVENTS_UNDELIVERED", NeedsOperator, RestartNode, CallSupport)
  /** One of the upgrade's online jobs failed. */
  case object OnlineJobFailed extends ProblemCode("ONLINE_JOB_FAILED", NeedsOperator, Retry, CheckDatabase)
  /** An online job is done, but not with everything. */
  case object OnlineJobLeftSome extends ProblemCode("ONLINE_JOB_LEFT_SOME", Information, CallSupport)

  /** A part of the system did not answer in time, so what is wrong with it is not known. */
  case object NoAnswer extends ProblemCode("NO_ANSWER", RetriesItself, CheckDatabase, RestartNode)
  /** A node of the cluster did not answer. */
  case object NodeSilent extends ProblemCode("NODE_SILENT", RetriesItself, RestartNode)
  /** A node was removed from the cluster without having left: it crashed or could not be reached. */
  case object NodeLost extends ProblemCode("NODE_LOST", NeedsOperator, RestartNode)
  /** Nodes run different versions: a rolling upgrade is under way. */
  case object VersionsDiffer extends ProblemCode("VERSIONS_DIFFER", Information)

  /** Every code, in the order they are listed among problems of one severity. */
  val all: Seq[ProblemCode] = Seq(DatabaseNoConnection, DatabaseNoSpace, DatabaseReadOnly, DatabaseLock, DatabaseTimeout, DatabaseNoResources,
    DatabaseConflict, DatabaseOther, NodeLost, NodeSilent, NoAnswer, ReadModelDown, SubscriberStopped, RegistryChanged, BuildLacksContext, BuildFails, ReadModelNeedsRebuild, OnlineJobFailed,
    RecordHasAGap, RecordFails, MoreRecords, EventsUndelivered, BuildWaitsForBus, BuildStandsStill, PartRebuildFails, VersionsDiffer,
    ReadModelCatchesUp, SubscriberBehind, BuildHeld, RecordNotRestored, OnlineJobLeftSome, TablesNotDropped, TablesOfNoOne)

  /** The problem of a `DatabaseFailure`, by its code. */
  def ofDatabase(code: String): ProblemCode = all.find(_.name == "DATABASE_" + code).getOrElse(DatabaseOther)
}

/** A read model or another subscriber a problem stops, by the name of its actor; `inBuild`: its build in progress, not the
  * one that serves. */
case class Affected(name: String, inBuild: Boolean = false)

/** The aggregate a problem is about: its type's class name, its id and the version it fails at, when known. */
case class ProblemRecord(aggregateType: String, aggregateId: AggregateId, version: Option[AggregateVersion])

/**
  * One thing that is wrong (O2). `subject`: what it is about, such as "ShoppingCart 1001", "database" or a node; never
  * content. `cause`: one line. `since`: when known. `affects`: the read models it stops. `node`: the node it was seen on,
  * for what is a node's own.
  */
case class Problem(code: ProblemCode, subject: String, cause: String, since: Option[Instant] = None, affects: Seq[Affected] = Nil,
                   record: Option[ProblemRecord] = None, node: Option[String] = None) {
  def severity: Severity = code.severity
  def actions: Seq[ProblemAction] = code.actions
}

/** A node of the cluster as the one that answered sees it: its `host:port`, its app-version (empty when it set none), and
  * whether it answered. */
case class NodeView(name: String, version: String, answered: Boolean)

/** Everything that is wrong now, the most urgent first, as the node `answeredBy` collected it from every node. An empty
  * list means that every source answered and none had a problem. */
case class Problems(at: Instant, answeredBy: String, nodes: Seq[NodeView], problems: Seq[Problem])
