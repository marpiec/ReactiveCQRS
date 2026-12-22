package io.reactivecqrs.core.rebuild

import io.reactivecqrs.core.util.{Ddl, SchemaLock}

import io.reactivecqrs.core.rebuild.ProjectionBuilder.BuildPosition
import scalikejdbc._

import scala.collection.mutable
import io.reactivecqrs.core.util.SqlLogging.withoutValues

/** One build of a projection (D57): its number, the projection version it builds, the suffix of its tables, the name
  * its subscriptions are stored under, the context versions of the types whose states it receives (D63), and how far
  * it got while building (D61). Build 0 is a projection adopted from 0.12: no suffix, its class name as subscriber.
  * `types` (O4): the aggregate types it receives, `true` for those whose states it receives; empty until its projection
  * said them. */
case class BuildRecord(name: String, number: Int, version: Int, suffix: String, subscriber: String, contexts: Map[String, Int],
                       position: BuildPosition, types: Map[String, Boolean] = Map.empty) {
  /** The types whose states it receives. */
  def states: Set[String] = types.collect { case (typeName, true) => typeName }.toSet
}

/** F353: a table or a sequence named after one of a projection's stores that no build records. `suffix`: what follows the
  * store's name, a build's (`_v<n>`, `_v<n>_b<m>`) or none for the name 0.12 used; `empty`: a table without rows (a
  * sequence counts as empty). */
case class Orphan(objectName: String, sequence: Boolean, suffix: String, empty: Boolean)

/** A projection as the registry knows it: the build that serves and the one in progress, if any, and a targeted
  * rebuild of the active build that has not ended (D63). */
case class RegisteredProjection(name: String, active: Option[BuildRecord], building: Option[BuildRecord], pendingTarget: Option[String] = None)

/** What 0.12's rebuild recorded (`components_versions`): the version of each projection by name and of each aggregate
  * context by type, as last built. */
case class LegacyVersions(projections: Map[String, Int], aggregates: Map[String, Int])

/**
  * The projections and their builds (D57, D70): one row per projection name holds the active build and the build in
  * progress, so a switch is one update; each build records the tables and sequences it named, so a retired build is
  * dropped whole (F94).
  */
trait ProjectionRegistry {

  /** The projection `name`, if the registry has it. */
  def projection(name: String): Option[RegisteredProjection]

  /** Every build of `name` the registry has: the active one, the one in progress, and any retired or abandoned one not
    * dropped yet (a stop came first, F116). */
  def builds(name: String): Seq[BuildRecord]

  /** Records a projection 0.12 built (D81) as active build 0, with its tables and subscription rows as they are. */
  def adopt(name: String, version: Int, subscriber: String, contexts: Map[String, Int]): BuildRecord

  /** Starts the next build of `name`, which must have none in progress; the first build of a projection is also
    * recorded as active, as nothing else serves. */
  def startBuild(name: String, version: Int, contexts: Map[String, Int]): BuildRecord

  /** The number and the suffix `startBuild` would give the next build of `name` at `version`. */
  def nextBuild(name: String, version: Int): (Int, String)

  /** D70: the build in progress becomes the active one, in one update; false when it is not in progress any more. */
  def switch(name: String, build: Int): Boolean

  /** Forgets the build in progress (a newer version of the code supersedes it); its tables go with `drop`. */
  def abandon(name: String, build: Int): Unit

  /** Keeps how far the build got (D61), and adds the time it was built since the last save (O4). */
  def savePosition(name: String, build: Int, position: BuildPosition, workedMillis: Long = 0L): Unit

  /** Keeps the types the build receives, `true` for those whose states it does (O4). */
  def saveTypes(name: String, build: Int, types: Map[String, Boolean]): Unit = ()

  /** An operator skipped a record in the build (O4). */
  def countSkipped(name: String, build: Int): Unit = ()

  /** Adds the build, which replaced one of `fromVersion` and read `records` aggregates, to the projection's history. */
  def finished(name: String, build: Int, fromVersion: Option[Int], records: Long): Unit = ()

  /** The builds of the projection that finished, the last one first (O4); kept until the projection is removed. */
  def history(name: String): Seq[FinishedBuild] = Seq.empty

  /** A targeted rebuild of the active build begins (`Some`) or ends (`None`); one begun and not ended runs again at start. */
  def setPendingTarget(name: String, target: Option[String]): Unit

  /** A table (or a sequence, `sequence = true`) a build created, dropped with the build. F354: with `fresh` (the build
    * has applied nothing yet), a relation of that name that is there when the build first records it was left by a build
    * the registry forgot, and is dropped in the same transaction. Another owner's claim is a conflict,
    * including a different spelling of the same unquoted identifier. */
  def recordObject(name: String, build: Int, objectName: String, sequence: Boolean, fresh: Boolean = false): Unit

  /** Drops the build's tables and sequences and forgets it; the caller removes its subscriptions. Refused, by an
    * exception, for the build that serves or is being built; its locks wait at most `Ddl.LockTimeout` each (B5). */
  def drop(name: String, build: Int): Unit

  /** No build of the projection serves or is being built any more: it is removed from the code, and all can be dropped. */
  def deactivate(name: String): Unit

  /** The tables and sequences the build records. */
  def objectNames(name: String, build: Int): Seq[String] = Seq.empty

  /** The disk space these tables take with their indexes, in bytes; 0 for those that are gone. */
  def sizeOf(objects: Seq[String]): Long = 0L

  /** F353: the tables and sequences, in the current schema, named after the projection's own stores (the names its
    * builds record, less their suffixes) that no build of any projection records: a store's name followed by a build's
    * suffix (`_v<n>`, `_v<n>_b<m>`: left by a build a reset registry forgot) or by nothing (the name 0.12 used). Never a
    * name of a build the projection has, made or not, nor a table of the library's. It only reads. */
  def orphans(name: String): Seq[Orphan]

  /** Drops one orphan, in a transaction of its own whose lock waits at most `Ddl.LockTimeout`; false when a build
    * recorded the name meanwhile, and it stays. */
  def dropOrphan(orphan: Orphan): Boolean

  /** Forgets the projection; its builds must be dropped first. */
  def remove(name: String): Unit

  /** What 0.12's rebuild recorded, empty when it recorded nothing. */
  def legacyVersions(): LegacyVersions
}

/** How builds name their tables and subscriptions. */
object ProjectionRegistry {
  private[rebuild] val log = org.slf4j.LoggerFactory.getLogger(classOf[ProjectionRegistry])

  /** The suffix of a build's tables: `_v<version>` for the first build of a version, then `_v<version>_b<build>`. */
  def suffix(version: Int, build: Int, versionBuilt: Boolean): String = if (versionBuilt) "_v" + version + "_b" + build else "_v" + version

  /** The library's own tables and sequences, which are never an orphan of a projection whatever it names its tables. */
  val Reserved: Set[String] = Set("events", "noop_events", "events_to_publish", "aggregates", "snapshots", "schema_steps", "events_archive",
    "aggregate_lineage", "history_rewrites", "restore_failures", "online_jobs", "subscriptions", "subscription_failures", "sagas",
    "commands_responses", "types_names", "projections", "projection_builds", "projection_build_objects", "projection_history", "components_versions", "event_bus",
    "events_to_route", "events_seq", "subscriptions_seq", "commands_responses_seq", "types_names_seq", "event_bus_seq", "events_to_route_seq",
    "aggregates_uids_seq", "commands_uids_seq", "sagas_uids_seq")

  /** The name a build's subscriptions are stored under. */
  def subscriber(name: String, suffix: String): String = "projection:" + name + suffix

  private[rebuild] def contextsText(contexts: Map[String, Int]): String = contexts.toSeq.sorted.map { case (t, v) => t + "=" + v }.mkString(";")
  private[rebuild] def contextsOf(text: String): Map[String, Int] =
    text.split(';').filter(_.nonEmpty).map(entry => entry.takeWhile(_ != '=') -> entry.dropWhile(_ != '=').drop(1).toInt).toMap
}

/** The registry in PostgreSQL: the tables `projections`, `projection_builds`, `projection_build_objects` and
  * `projection_history`. */
class PostgresProjectionRegistry extends ProjectionRegistry {

  import ProjectionRegistry._

  /** Creates the tables it needs, when missing; returns this registry. */
  def initSchema(): PostgresProjectionRegistry = SchemaLock {
    DB.autoCommit { implicit session =>
      sql"""CREATE TABLE IF NOT EXISTS projections (
           |  name VARCHAR(255) NOT NULL PRIMARY KEY,
           |  active_build INT,
           |  building_build INT,
           |  last_build INT NOT NULL,
           |  switched TIMESTAMP,
           |  pending_target TEXT)""".stripMargin.execute()
      sql"""CREATE TABLE IF NOT EXISTS projection_builds (
           |  name VARCHAR(255) NOT NULL,
           |  build INT NOT NULL,
           |  version INT NOT NULL,
           |  suffix VARCHAR(64) NOT NULL,
           |  subscriber VARCHAR(255) NOT NULL,
           |  contexts TEXT NOT NULL,
           |  bulk_done BOOLEAN NOT NULL DEFAULT false,
           |  position BIGINT NOT NULL DEFAULT 0,
           |  type_index INT NOT NULL DEFAULT 0,
           |  created TIMESTAMP NOT NULL,
           |  types TEXT,
           |  worked_ms BIGINT NOT NULL DEFAULT 0,
           |  skipped INT NOT NULL DEFAULT 0,
           |  PRIMARY KEY (name, build))""".stripMargin.execute()
      sql"""CREATE TABLE IF NOT EXISTS projection_history (
           |  name VARCHAR(255) NOT NULL,
           |  build INT NOT NULL,
           |  from_version INT,
           |  version INT NOT NULL,
           |  records BIGINT NOT NULL,
           |  worked_ms BIGINT NOT NULL,
           |  skipped INT NOT NULL,
           |  bytes BIGINT NOT NULL,
           |  started TIMESTAMP NOT NULL,
           |  finished TIMESTAMP NOT NULL,
           |  PRIMARY KEY (name, build))""".stripMargin.execute()
      sql"""CREATE TABLE IF NOT EXISTS projection_build_objects (
           |  name VARCHAR(255) NOT NULL,
           |  build INT NOT NULL,
           |  object_name VARCHAR(255) NOT NULL,
           |  is_sequence BOOLEAN NOT NULL,
           |  PRIMARY KEY (name, build, object_name, is_sequence))""".stripMargin.execute()
    }
    Ddl.addColumn("projections", "pending_target", "TEXT") // F185: only when it is missing
    Ddl.addColumn("projection_builds", "type_index", "INT NOT NULL DEFAULT 0") // D96: the bulk pass's type
    Ddl.addColumn("projection_builds", "types", "TEXT") // O4
    Ddl.addColumn("projection_builds", "worked_ms", "BIGINT NOT NULL DEFAULT 0")
    Ddl.addColumn("projection_builds", "skipped", "INT NOT NULL DEFAULT 0")
    // Unquoted ASCII identifiers share one PostgreSQL namespace, including tables and sequences.
    // F361: old registries may contain conflicting claims. Leave them intact and retry at next startup.
    try Ddl.createIndex("projection_build_objects_owner_idx",
      """CREATE UNIQUE INDEX IF NOT EXISTS projection_build_objects_owner_idx ON projection_build_objects (lower(object_name COLLATE "C"))""")
    catch {
      case e: java.sql.SQLException if e.getSQLState == "23505" =>
        log.warn("Multiple builds claim the same relation in projection_build_objects. Resolve duplicate names ignoring case. " +
          "Ownership checks remain active without the unique index, which will be retried at the next start (F361).")
    }
    this
  }

  // O4: a plan reads what a version before this one left, which may not have the later columns.
  private def build(rs: WrappedResultSet): BuildRecord = {
    val columns = (1 to rs.metaData.getColumnCount).map(rs.metaData.getColumnName).toSet
    BuildRecord(rs.string("name"), rs.int("build"), rs.int("version"), rs.string("suffix"), rs.string("subscriber"), contextsOf(rs.string("contexts")),
      BuildPosition(rs.boolean("bulk_done"), rs.long("position"), if (columns("type_index")) rs.int("type_index") else 0),
      if (columns("types")) rs.stringOpt("types").fold(Map.empty[String, Boolean])(contextsOf(_).map { case (t, state) => t -> (state == 1) }) else Map.empty)
  }

  private def buildOf(name: String, number: Int)(implicit session: DBSession): Option[BuildRecord] =
    sql"""SELECT * FROM projection_builds WHERE name = $name AND build = $number""".map(build).single()

  override def projection(name: String): Option[RegisteredProjection] = DB.readOnly { implicit session =>
    sql"""SELECT active_build, building_build, pending_target FROM projections WHERE name = $name""".map(rs => (rs.intOpt(1), rs.intOpt(2), rs.stringOpt(3)))
      .single().map { case (active, building, pending) =>
        RegisteredProjection(name, active.flatMap(buildOf(name, _)), building.flatMap(buildOf(name, _)), pending)
      }
  }

  override def builds(name: String): Seq[BuildRecord] = DB.readOnly { implicit session =>
    sql"""SELECT * FROM projection_builds WHERE name = $name ORDER BY build""".map(build).list()
  }

  override def adopt(name: String, version: Int, subscriber: String, contexts: Map[String, Int]): BuildRecord = DB.localTx { implicit session =>
    sql"""INSERT INTO projections (name, active_build, last_build) VALUES ($name, 0, 0)""".update()
    insertBuild(BuildRecord(name, 0, version, "", subscriber, contexts, BuildPosition(bulkDone = true, 0L)))
  }

  override def nextBuild(name: String, version: Int): (Int, String) = DB.readOnly { implicit session =>
    val number = sql"""SELECT last_build FROM projections WHERE name = $name""".map(_.int(1)).single().map(_ + 1).getOrElse(1)
    val versionBuilt = sql"""SELECT EXISTS (SELECT 1 FROM projection_builds WHERE name = $name AND version = $version)""".map(_.boolean(1)).single().get
    (number, ProjectionRegistry.suffix(version, number, versionBuilt))
  }

  override def startBuild(name: String, version: Int, contexts: Map[String, Int]): BuildRecord = DB.localTx { implicit session =>
    val registered = sql"""SELECT building_build, last_build FROM projections WHERE name = $name FOR UPDATE""".map(rs => (rs.intOpt(1), rs.int(2))).single()
    registered.flatMap(_._1).foreach(b => throw new IllegalStateException("Projection " + name + " is being built already (build " + b + ")"))
    val number = registered.map(_._2 + 1).getOrElse(1)
    val versionBuilt = sql"""SELECT EXISTS (SELECT 1 FROM projection_builds WHERE name = $name AND version = $version)""".map(_.boolean(1)).single().get
    val suffix = ProjectionRegistry.suffix(version, number, versionBuilt)
    registered match {
      case Some(_) => sql"""UPDATE projections SET building_build = $number, last_build = $number, active_build = coalesce(active_build, $number)
                           | WHERE name = $name""".stripMargin.update()
      case None => sql"""INSERT INTO projections (name, active_build, building_build, last_build) VALUES ($name, $number, $number, $number)""".update()
    }
    insertBuild(BuildRecord(name, number, version, suffix, ProjectionRegistry.subscriber(name, suffix), contexts, BuildPosition.Start))
  }

  private def insertBuild(record: BuildRecord)(implicit session: DBSession): BuildRecord = {
    sql"""INSERT INTO projection_builds (name, build, version, suffix, subscriber, contexts, bulk_done, position, type_index, created)
         | VALUES (${record.name}, ${record.number}, ${record.version}, ${record.suffix}, ${record.subscriber}, ${contextsText(record.contexts)},
         |   ${record.position.bulkDone}, ${record.position.position}, ${record.position.typeIndex}, current_timestamp)""".stripMargin.update()
    record
  }

  override def switch(name: String, build: Int): Boolean = DB.autoCommit { implicit session =>
    sql"""UPDATE projections SET active_build = building_build, building_build = NULL, switched = current_timestamp
         | WHERE name = $name AND building_build = $build""".stripMargin.update() == 1
  }

  override def abandon(name: String, build: Int): Unit = DB.autoCommit { implicit session =>
    // A first build is also active. Clear both pointers atomically, only while still building.
    sql"""UPDATE projections SET building_build = NULL, active_build = NULLIF(active_build, $build)
         | WHERE name = $name AND building_build = $build""".stripMargin.update()
  }

  override def savePosition(name: String, build: Int, position: BuildPosition, workedMillis: Long): Unit = DB.autoCommit { implicit session =>
    sql"""UPDATE projection_builds SET bulk_done = ${position.bulkDone}, position = ${position.position}, type_index = ${position.typeIndex},
         |   worked_ms = worked_ms + $workedMillis WHERE name = $name AND build = $build""".stripMargin.update()
  }

  override def saveTypes(name: String, build: Int, types: Map[String, Boolean]): Unit = DB.autoCommit { implicit session =>
    val text = contextsText(types.map { case (t, state) => t -> (if (state) 1 else 0) })
    sql"""UPDATE projection_builds SET types = $text WHERE name = $name AND build = $build""".update()
  }

  override def countSkipped(name: String, build: Int): Unit = DB.autoCommit { implicit session =>
    sql"""UPDATE projection_builds SET skipped = skipped + 1 WHERE name = $name AND build = $build""".update()
  }

  override def finished(name: String, build: Int, fromVersion: Option[Int], records: Long): Unit = {
    val bytes = sizeOf(objectNames(name, build))
    DB.autoCommit { implicit session =>
      sql"""INSERT INTO projection_history (name, build, from_version, version, records, worked_ms, skipped, bytes, started, finished)
           | SELECT name, build, cast($fromVersion AS INT), version, cast($records AS BIGINT), worked_ms, skipped, cast($bytes AS BIGINT), created, current_timestamp
           |   FROM projection_builds WHERE name = $name AND build = $build
           | ON CONFLICT (name, build) DO UPDATE SET from_version = excluded.from_version, version = excluded.version, records = excluded.records,
           |   worked_ms = excluded.worked_ms, skipped = excluded.skipped, bytes = excluded.bytes, started = excluded.started,
           |   finished = excluded.finished""".stripMargin.update()
    }
  }

  override def history(name: String): Seq[FinishedBuild] = DB.readOnly { implicit session =>
    if (!Ddl.has("projection_history")) Nil
    else sql"""SELECT * FROM projection_history WHERE name = $name ORDER BY finished DESC, build DESC"""
      .map(rs => FinishedBuild(rs.string("name"), rs.int("build"), rs.intOpt("from_version"), rs.int("version"), rs.long("records"), rs.long("worked_ms"),
        rs.int("skipped"), rs.long("bytes"), rs.timestamp("started").toInstant, rs.timestamp("finished").toInstant)).list()
  }

  override def setPendingTarget(name: String, target: Option[String]): Unit = DB.autoCommit { implicit session =>
    sql"""UPDATE projections SET pending_target = $target WHERE name = $name""".update()
  }

  override def recordObject(name: String, build: Int, objectName: String, sequence: Boolean, fresh: Boolean): Unit = {
    val leftover = DB.localTx { implicit session =>
      val physical = objectName.toLowerCase(java.util.Locale.ROOT)
      // Serialize even the first claim for an absent name when the optional index could not be installed.
      sql"""SELECT pg_advisory_xact_lock(hashtext(current_schema() || '.projection_build_objects'), hashtext($physical))""".map(_ => ()).single()
      val owners = sql"""SELECT name, build, is_sequence FROM projection_build_objects WHERE lower(object_name COLLATE "C") = $physical
                        | FOR UPDATE""".stripMargin.map(rs => (rs.string(1), rs.int(2), rs.boolean(3))).list()
      owners.foreach { case (owner, number, kind) =>
        if (owner != name || number != build || kind != sequence)
          throw new IllegalStateException(physical + " belongs to " + owner + " build " + number + ", conflicting claim by " + name + " build " + build)
      }
      val added = owners.isEmpty
      if (added) sql"""INSERT INTO projection_build_objects (name, build, object_name, is_sequence)
                      | VALUES ($name, $build, $physical, $sequence)""".stripMargin.update()
      // F354: what is there under a new build's name before the build made it is a forgotten build's.
      val found = added && fresh && build > 0 && objectName.matches("[a-zA-Z0-9_]+") && Ddl.has(physical)
      if (found) {
        SQL("SET LOCAL lock_timeout = '" + Ddl.LockTimeout.toMillis + "ms'").execute.apply()
        SQL((if (sequence) "DROP SEQUENCE IF EXISTS " else "DROP TABLE IF EXISTS ") + physical).execute.apply()
      }
      found
    }
    if (leftover) ProjectionRegistry.log.warn("Projection " + name + ": " + objectName + " was there before build " + build +
      " made it (left by a build the registry does not have); it was dropped, so the build starts empty (F354)")
  }

  // The names were checked when the stores were made (identifiers of letters, digits and underscores). B5: a build that
  // serves or is being built is never dropped; one that does neither never does again, so the row needs no lock, which the
  // supervisor would wait for as long as a DROP waits for its table's (F374). The owners of each table are read right before it goes.
  override def drop(name: String, build: Int): Unit = DB.localTx { implicit session =>
    SQL("SET LOCAL lock_timeout = '" + Ddl.LockTimeout.toMillis + "ms'").execute.apply()
    val pointers = sql"""SELECT active_build, building_build FROM projections WHERE name = $name"""
      .map(rs => rs.intOpt(1).toSeq ++ rs.intOpt(2)).single().getOrElse(Nil)
    if (pointers.contains(build)) throw new IllegalStateException("Build " + build + " of " + name + " serves or is being built; it is not dropped")
    sql"""SELECT object_name, is_sequence FROM projection_build_objects WHERE name = $name AND build = $build""".map(rs => (rs.string(1), rs.boolean(2))).list()
      .foreach { case (objectName, sequence) =>
        require(objectName.matches("[a-zA-Z0-9_]+"), "Invalid table or sequence name of build " + build + " of " + name + ": " + objectName)
        // A legacy registry may have several owners. Retire only this claim while another still owns the object.
        val shared = sql"""SELECT EXISTS (SELECT 1 FROM projection_build_objects
                          | WHERE lower(object_name COLLATE "C") = ${objectName.toLowerCase(java.util.Locale.ROOT)}
                          | AND (name <> $name OR build <> $build))""".stripMargin.map(_.boolean(1)).single().get
        if (!shared) SQL((if (sequence) "DROP SEQUENCE IF EXISTS " else "DROP TABLE IF EXISTS ") + objectName).execute.apply()
      }
    sql"""DELETE FROM projection_build_objects WHERE name = $name AND build = $build""".update()
    sql"""DELETE FROM projection_builds WHERE name = $name AND build = $build""".update()
  }

  override def deactivate(name: String): Unit = DB.autoCommit { implicit session =>
    sql"""UPDATE projections SET active_build = NULL, building_build = NULL WHERE name = $name""".update()
  }

  // Asked before the first start on a database of 0.12 too, which has no such table (F372).
  override def objectNames(name: String, build: Int): Seq[String] = DB.readOnly { implicit session =>
    if (!Ddl.has("projection_build_objects")) Nil
    else sql"""SELECT object_name FROM projection_build_objects WHERE name = $name AND build = $build ORDER BY is_sequence, object_name""".map(_.string(1)).list()
  }

  override def sizeOf(objects: Seq[String]): Long = if (objects.isEmpty) 0L else DB.readOnly { implicit session =>
    sql"""SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         | WHERE n.nspname = current_schema() AND c.relname::text IN (${objects.map(_.toLowerCase(java.util.Locale.ROOT))})""".stripMargin
      .map(_.long(1)).single().getOrElse(0L)
  }

  // PostgreSQL keeps unquoted names in lower case, so the names are compared in lower case.
  override def orphans(name: String): Seq[Orphan] = DB.readOnly { implicit session =>
    val suffixes = sql"""SELECT build, suffix FROM projection_builds WHERE name = $name""".map(rs => rs.int(1) -> rs.string(2).toLowerCase).list().toMap
    val roots = sql"""SELECT build, object_name, is_sequence FROM projection_build_objects WHERE name = $name"""
      .map(rs => (rs.int(1), rs.string(2).toLowerCase, rs.boolean(3))).list()
      .flatMap { case (build, objectName, sequence) =>
        suffixes.get(build).filter(objectName.endsWith).map(suffix => (objectName.dropRight(suffix.length), sequence))
      }.distinct.sorted
    val recorded = sql"""SELECT object_name FROM projection_build_objects""".map(_.string(1).toLowerCase).list().toSet
    val kept = recorded ++ roots.flatMap { case (root, _) => suffixes.values.map(root + _) } ++ ProjectionRegistry.Reserved
    roots.flatMap { case (root, sequence) =>
      val kinds = if (sequence) Seq("S") else Seq("r", "p")
      sql"""SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           | WHERE n.nspname = current_schema() AND c.relkind::text IN ($kinds) AND left(c.relname::text, ${root.length}) = $root"""
        .stripMargin.map(_.string(1)).list()
        .filter(o => o.matches("[a-z0-9_]+") && !kept.contains(o) && (o == root || o.drop(root.length).matches("_v[0-9]+(_b[0-9]+)?")))
        .map(o => Orphan(o, sequence, o.drop(root.length), sequence || SQL("SELECT NOT EXISTS (SELECT 1 FROM " + o + ")").map(_.boolean(1)).single.apply().get))
    }.distinct
  }

  override def dropOrphan(orphan: Orphan): Boolean = DB.localTx { implicit session =>
    require(orphan.objectName.matches("[a-z0-9_]+"), "Invalid table or sequence name: " + orphan.objectName)
    // An unclaimed name has no row to lock. Exclude new claims between the check and the DROP.
    // This blocks all builds recording objects while the DROP waits for its lock (up to Ddl.LockTimeout).
    SQL("SET LOCAL lock_timeout = '" + Ddl.LockTimeout.toMillis + "ms'").execute.apply()
    sql"LOCK TABLE projection_build_objects IN SHARE ROW EXCLUSIVE MODE".execute()
    val recorded = sql"""SELECT EXISTS (SELECT 1 FROM projection_build_objects WHERE lower(object_name COLLATE "C") = ${orphan.objectName})""".map(_.boolean(1)).single().get
    if (!recorded) {
      SQL((if (orphan.sequence) "DROP SEQUENCE IF EXISTS " else "DROP TABLE IF EXISTS ") + orphan.objectName).execute.apply()
    }
    !recorded
  }

  override def remove(name: String): Unit = DB.autoCommit { implicit session =>
    sql"""DELETE FROM projection_history WHERE name = $name""".update()
    sql"""DELETE FROM projections WHERE name = $name""".update()
  }

  override def legacyVersions(): LegacyVersions = DB.readOnly { implicit session =>
    val exists = sql"""SELECT to_regclass('components_versions') IS NOT NULL""".map(_.boolean(1)).single().getOrElse(false)
    if (!exists) LegacyVersions(Map.empty, Map.empty) else {
      val rows = sql"""SELECT component_name, component_type, component_version FROM components_versions""".map(rs => (rs.string(1), rs.short(2), rs.int(3))).list()
      LegacyVersions(rows.collect { case (n, 2, v) => n -> v }.toMap, rows.collect { case (n, 1, v) => n -> v }.toMap)
    }
  }
}

/** The registry in memory, for tests; `legacy` stands for what 0.12 recorded. */
class MemoryProjectionRegistry extends ProjectionRegistry {

  private case class Row(active: Option[Int], building: Option[Int], last: Int, pendingTarget: Option[String] = None)
  private val rows = mutable.Map[String, Row]()
  private val records = mutable.Map[(String, Int), BuildRecord]()
  private val objects = mutable.Map[(String, Int), Set[(String, Boolean)]]()
  private val worked = mutable.Map[(String, Int), Long]().withDefaultValue(0L)
  private val skipped = mutable.Map[(String, Int), Int]().withDefaultValue(0)
  private val started = mutable.Map[(String, Int), java.time.Instant]()
  private var finishedBuilds = Vector[FinishedBuild]()
  @volatile var legacy: LegacyVersions = LegacyVersions(Map.empty, Map.empty)

  /** The tables and sequences the build recorded (`true`: a sequence). */
  def objectsOf(name: String, build: Int): Set[(String, Boolean)] = synchronized(objects.getOrElse((name, build), Set.empty))

  override def projection(name: String): Option[RegisteredProjection] = synchronized {
    rows.get(name).map(row => RegisteredProjection(name, row.active.flatMap(b => records.get((name, b))), row.building.flatMap(b => records.get((name, b))),
      row.pendingTarget))
  }

  override def builds(name: String): Seq[BuildRecord] = synchronized(records.collect { case ((n, _), b) if n == name => b }.toSeq.sortBy(_.number))

  override def setPendingTarget(name: String, target: Option[String]): Unit = synchronized {
    rows.get(name).foreach(row => rows(name) = row.copy(pendingTarget = target))
  }

  override def adopt(name: String, version: Int, subscriber: String, contexts: Map[String, Int]): BuildRecord = synchronized {
    require(!rows.contains(name), "Projection " + name + " is registered already")
    rows(name) = Row(Some(0), None, 0)
    val record = BuildRecord(name, 0, version, "", subscriber, contexts, BuildPosition(bulkDone = true, 0L))
    records((name, 0)) = record
    record
  }

  override def nextBuild(name: String, version: Int): (Int, String) = synchronized {
    val number = rows.get(name).map(_.last + 1).getOrElse(1)
    (number, ProjectionRegistry.suffix(version, number, records.exists { case ((n, _), b) => n == name && b.version == version }))
  }

  override def startBuild(name: String, version: Int, contexts: Map[String, Int]): BuildRecord = synchronized {
    val registered = rows.get(name)
    registered.flatMap(_.building).foreach(b => throw new IllegalStateException("Projection " + name + " is being built already (build " + b + ")"))
    val number = registered.map(_.last + 1).getOrElse(1)
    val suffix = ProjectionRegistry.suffix(version, number, records.exists { case ((n, _), b) => n == name && b.version == version })
    rows(name) = registered.map(row => row.copy(active = row.active.orElse(Some(number)), building = Some(number), last = number))
      .getOrElse(Row(Some(number), Some(number), number))
    val record = BuildRecord(name, number, version, suffix, ProjectionRegistry.subscriber(name, suffix), contexts, BuildPosition.Start)
    records((name, number)) = record
    started((name, number)) = java.time.Instant.now
    record
  }

  override def switch(name: String, build: Int): Boolean = synchronized {
    rows.get(name).filter(_.building.contains(build)).exists { row =>
      rows(name) = row.copy(active = Some(build), building = None)
      true
    }
  }

  override def abandon(name: String, build: Int): Unit = synchronized {
    rows.get(name).filter(_.building.contains(build)).foreach(row => rows(name) = row.copy(building = None, active = row.active.filterNot(_ == build)))
  }

  override def savePosition(name: String, build: Int, position: BuildPosition, workedMillis: Long): Unit = synchronized {
    records.get((name, build)).foreach(b => records((name, build)) = b.copy(position = position))
    worked((name, build)) += workedMillis
  }

  override def saveTypes(name: String, build: Int, types: Map[String, Boolean]): Unit = synchronized {
    records.get((name, build)).foreach(b => records((name, build)) = b.copy(types = types))
  }

  override def countSkipped(name: String, build: Int): Unit = synchronized(skipped((name, build)) += 1)

  override def finished(name: String, build: Int, fromVersion: Option[Int], read: Long): Unit = synchronized {
    val now = java.time.Instant.now
    records.get((name, build)).foreach(b => finishedBuilds +:= FinishedBuild(name, build, fromVersion, b.version, read, worked((name, build)),
      skipped((name, build)), 0L, started.getOrElse((name, build), now), now))
  }

  override def history(name: String): Seq[FinishedBuild] = synchronized(finishedBuilds.filter(_.name == name))

  override def recordObject(name: String, build: Int, objectName: String, sequence: Boolean, fresh: Boolean): Unit = synchronized {
    val physical = objectName.toLowerCase(java.util.Locale.ROOT)
    objects.foreach { case ((owner, number), names) =>
      if (names.exists { case (obj, kind) => obj == physical && (owner != name || number != build || kind != sequence) })
        throw new IllegalStateException(physical + " belongs to " + owner + " build " + number + ", conflicting claim by " + name + " build " + build)
    }
    objects((name, build)) = objectsOf(name, build) + (physical -> sequence)
  }

  override def drop(name: String, build: Int): Unit = synchronized {
    if (rows.get(name).exists(row => row.active.contains(build) || row.building.contains(build)))
      throw new IllegalStateException("Build " + build + " of " + name + " serves or is being built; it is not dropped")
    objects -= ((name, build))
    records -= ((name, build))
  }

  override def deactivate(name: String): Unit = synchronized {
    rows.get(name).foreach(row => rows(name) = row.copy(active = None, building = None))
  }

  override def objectNames(name: String, build: Int): Seq[String] = objectsOf(name, build).toSeq.map(_._1).sorted

  override def orphans(name: String): Seq[Orphan] = Nil

  override def dropOrphan(orphan: Orphan): Boolean = false

  override def remove(name: String): Unit = synchronized {
    rows -= name
    finishedBuilds = finishedBuilds.filterNot(_.name == name)
  }

  override def legacyVersions(): LegacyVersions = legacy
}
