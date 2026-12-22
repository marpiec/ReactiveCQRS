package io.reactivecqrs.core.rebuild

import java.time.Instant

import io.reactivecqrs.core.rebuild.ProjectionBuilder.BuildPosition
import io.reactivecqrs.core.util.Ddl
import io.reactivecqrs.core.util.SqlLogging.withoutValues
import scalikejdbc._

import scala.concurrent.duration._

/** A managed projection as the code has it: what `Projections.start` is given. `legacySubscriber`: the name of its class,
  * under which 0.12 stored its versions; only a database 0.12 wrote needs it. */
case class ProjectionCode(name: String, version: Int, legacySubscriber: String = "")

/** O4: a build that replaced the one before it, kept after its tables are gone.
  *
  * @param fromVersion the version of the build it replaced; None for a projection's first build
  * @param records the aggregates it read
  * @param workedMillis how long it was being built: its waits for a turn and the time the system was down are not in it
  * @param skipped the records an operator skipped in it
  * @param bytes the disk space of its tables, with their indexes, when it replaced the other
  * @param started when it was asked for
  * @param finished when it replaced the other */
case class FinishedBuild(name: String, build: Int, fromVersion: Option[Int], version: Int, records: Long, workedMillis: Long, skipped: Int,
                         bytes: Long, started: Instant, finished: Instant)

/** Why a projection is built from the store when this code starts. */
sealed trait BuildReason
object BuildReason {
  /** It has no read model yet. */
  case object First extends BuildReason
  /** Its read model was built at another version of the projection. */
  case class OtherVersion(from: Int) extends BuildReason
  /** The versions of these aggregate contexts, whose states it receives, changed since (D63). `certain` is false when
    * its read model does not say which states it receives, as one built before 1.0.10: it may not be built then. */
  case class ChangedContexts(types: Seq[String], certain: Boolean) extends BuildReason
  /** A build of this version was begun and goes on from where it stopped. */
  case class Unfinished(build: Int) extends BuildReason
}

/**
  * O4: a build this code would start.
  *
  * @param records how many aggregates it will read, by the types the read model it replaces receives; None when they are
  *                not known, as for a new projection
  * @param bytes the disk space the read model it replaces takes: the new one needs about as much until it replaces it
  * @param last the build of this projection that finished last, if one was recorded
  */
case class PlannedBuild(name: String, version: Int, reason: BuildReason, records: Option[Long], bytes: Long, last: Option[FinishedBuild]) {
  /** An estimate of the time it takes, from the last one's time per record; None without one to go by. */
  def estimate: Option[FiniteDuration] = for (l <- last if l.records > 0 && l.workedMillis > 0; n <- records) yield (l.workedMillis.toDouble / l.records * n).toLong.millis
}

/**
  * O4: what the code would build, and why: the supervisors decide by the same functions when they start, so a plan read
  * before an update and the update cannot differ, but for what happens between them.
  */
object UpdatePlan {

  /** The versions of `states`' contexts that are not those the build was made with. */
  private[rebuild] def changedContexts(build: BuildRecord, contexts: Map[String, Int], states: Set[String]): Seq[String] =
    states.filter(t => contexts.get(t).exists(version => build.contexts.get(t).exists(_ != version))).toSeq.sorted

  /** The build in progress, when it is of another version than the code's: it is given up. */
  private[rebuild] def superseded(registered: RegisteredProjection, version: Int): Option[BuildRecord] = registered.building.filter(_.version != version)

  /** Whether the projection needs a build because of its own version. */
  private[rebuild] def versionChanged(registered: RegisteredProjection, version: Int): Boolean =
    registered.building.forall(_.version != version) && registered.active.forall(_.version != version)

  /** The build 0 a projection 0.12 built is adopted as (D81): at the version 0.12 recorded, or at the code's when it
    * recorded none. */
  private[rebuild] def adopted(code: ProjectionCode, contexts: Map[String, Int], legacy: LegacyVersions): BuildRecord = {
    val recorded = legacy.projections.get(code.name)
    BuildRecord(code.name, 0, recorded.getOrElse(code.version), "", code.legacySubscriber,
      contexts ++ recorded.fold(Map.empty[String, Int])(_ => legacy.aggregates), BuildPosition(bulkDone = true, 0L))
  }

  // A first build is active from its start, but finished nothing yet.
  private def served(registered: RegisteredProjection): Option[BuildRecord] = registered.active.filterNot(a => registered.building.exists(_.number == a.number))

  /** Why the projection is built when code of this version, with these context versions, starts; None when its read model
    * serves on as it is. */
  def reason(registered: Option[RegisteredProjection], version: Int, contexts: Map[String, Int]): Option[BuildReason] = registered match {
    case Some(projection) =>
      val going = projection.building.filter(_.version == version)
      val changed = going.orElse(projection.active).toSeq.flatMap(b => changedContexts(b, contexts, if (b.types.isEmpty) contexts.keySet else b.states))
      if (versionChanged(projection, version)) Some(served(projection).fold[BuildReason](BuildReason.First)(a => BuildReason.OtherVersion(a.version)))
      else if (changed.nonEmpty) Some(BuildReason.ChangedContexts(changed, certain = going.orElse(projection.active).exists(_.types.nonEmpty)))
      else going.map(b => BuildReason.Unfinished(b.number))
    case None => Some(BuildReason.First)
  }

  /**
    * What this code would build on the database of the default connection pool, in the order of `code`. It only reads, and
    * reads what a version before this one, 0.12 too, left; so a host can show it before an update, beside the running
    * system. `recorded`: the versions 0.12 left, for a host that completes them before the first start (from what it knows
    * of its own releases); None: as the database has them.
    */
  def read(code: Seq[ProjectionCode], contexts: Map[String, Int], recorded: Option[LegacyVersions] = None): Seq[PlannedBuild] = {
    val registry = new PostgresProjectionRegistry
    val registered = DB.readOnly { implicit session => Ddl.has("projections") && Ddl.has("projection_builds") }
    val legacy = recorded.getOrElse(registry.legacyVersions())
    val records = scala.collection.mutable.Map[String, Long]()
    code.flatMap { projection =>
      val known = (if (registered) registry.projection(projection.name) else None).orElse(
        if (hasSubscriptions(projection.legacySubscriber)) Some(RegisteredProjection(projection.name, Some(adopted(projection, contexts, legacy)), None)) else None)
      reason(known, projection.version, contexts).map { why =>
        val replaced = known.flatMap(served)
        PlannedBuild(projection.name, projection.version, why,
          known.flatMap(_.active).map(_.types.keys.toSeq).filter(_.nonEmpty).map(_.map(t => records.getOrElseUpdate(t, aggregatesOf(t))).sum),
          replaced.map(b => registry.sizeOf(registry.objectNames(projection.name, b.number))).getOrElse(0L),
          registry.history(projection.name).headOption)
      }
    }
  }

  // By the types' names, not through the names' store, which adds a name it does not know.
  private def hasSubscriptions(subscriber: String): Boolean = subscriber.nonEmpty && DB.readOnly { implicit session =>
    Ddl.has("subscriptions") && Ddl.has("types_names") &&
      sql"""SELECT EXISTS (SELECT 1 FROM subscriptions s JOIN types_names t ON t.id = s.subscriber_type_id WHERE t.name = $subscriber)"""
        .map(_.boolean(1)).single().contains(true)
  }

  private def aggregatesOf(typeName: String): Long = DB.readOnly { implicit session =>
    sql"""SELECT count(*) FROM aggregates a JOIN types_names t ON t.id = a.type_id WHERE a.base_id = a.id AND t.name = $typeName""".map(_.long(1)).single().getOrElse(0L)
  }
}
