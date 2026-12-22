package io.reactivecqrs.core.operations

import java.time.Instant

import io.reactivecqrs.core.util.SqlLogging.withoutValues
import scalikejdbc._

import scala.concurrent.duration._

/** A database session that holds a lock the application needs (O3): its process number (0: a prepared transaction), its
  * `state` as PostgreSQL gives it, since when (both None without the right to see it), how many of the application's
  * sessions wait for it now and since when the longest does, and the tables, where PostgreSQL tells. Never its query, which
  * can hold a customer's data. */
case class BlockingSession(pid: Int, state: Option[String], stateSince: Option[Instant], waiting: Int, waitingSince: Option[Instant], tables: Seq[String]) {
  /** The session and what it holds up, in one line. */
  def text(now: Instant): String = {
    def lasts(since: Instant) = BlockingSession.lasting(java.time.Duration.between(since, now))
    val who = if (pid == 0) "a prepared transaction" else "database session " + pid
    val doing = (state, stateSince) match {
      case (Some(s), Some(since)) => ", " + s + " for " + lasts(since)
      case (Some(s), None) => ", " + s
      case _ if pid == 0 => ""
      case _ => ", whose state the application's database user may not see"
    }
    val whose = if (tables.isEmpty) "" else " on " + tables.mkString(", ")
    who + doing + ", holds a lock" + whose + waitingSince.fold("")(since => if (waiting == 1) s" that 1 session waits for, for ${lasts(since)}" else s" that $waiting sessions wait for, the longest for ${lasts(since)}")
  }
}

object BlockingSession {
  private[operations] def lasting(d: java.time.Duration): String =
    if (d.toHours >= 2) s"${d.toHours} h" else if (d.toMinutes >= 2) s"${d.toMinutes} min" else s"${math.max(0L, d.getSeconds)} s"
}

/** What the database knows of the sessions that hold the application up. */
trait DatabaseSessions {
  /** The sessions at the head of a queue in which a session of this application's database user has waited for a lock for
    * at least `atLeast`. */
  def blocking(atLeast: FiniteDuration): Seq[BlockingSession]

  /** The sessions that hold a lock on one of the tables or sequences now, so it cannot be dropped. */
  def holding(tables: Seq[String]): Seq[BlockingSession]
}

/** As PostgreSQL knows them, asked on the default connection pool. */
object DatabaseSessions extends DatabaseSessions {

  // Only sessions that wait are looked into: finding out who blocks one briefly locks the server's table of locks.
  override def blocking(atLeast: FiniteDuration): Seq[BlockingSession] = DB.readOnly { implicit session =>
    sql"""WITH waiting AS MATERIALIZED (
         |   SELECT a.pid, a.query_start, pg_blocking_pids(a.pid) AS blockers FROM pg_stat_activity a
         |    WHERE a.datname = current_database() AND a.usename = current_user AND a.wait_event_type = 'Lock'
         |      AND a.query_start < clock_timestamp() - ${atLeast.toMillis} * interval '1 millisecond'),
         | heads AS (
         |   SELECT DISTINCT w.pid AS waiter, w.query_start, b.pid FROM waiting w CROSS JOIN LATERAL unnest(w.blockers) b(pid)
         |    WHERE NOT EXISTS (SELECT 1 FROM waiting other WHERE other.pid = b.pid)),
         | blockers AS (SELECT pid, count(*) AS waiters, min(query_start) AS since, array_agg(waiter) AS who FROM heads GROUP BY pid)
         | SELECT b.pid, s.state, s.state_change, b.waiters, b.since,
         |   (SELECT string_agg(DISTINCT c.relname::text, ',') FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
         |     WHERE NOT l.granted AND l.pid = ANY(b.who) AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()))
         | FROM blockers b LEFT JOIN pg_stat_activity s ON s.pid = b.pid ORDER BY b.since""".stripMargin.map(read).list()
  }

  override def holding(tables: Seq[String]): Seq[BlockingSession] = if (tables.isEmpty) Nil else DB.readOnly { implicit session =>
    sql"""SELECT coalesce(l.pid, 0), s.state, s.state_change, 0, NULL::timestamptz, string_agg(DISTINCT c.relname::text, ',')
         | FROM pg_locks l JOIN pg_class c ON c.oid = l.relation LEFT JOIN pg_stat_activity s ON s.pid = l.pid
         | WHERE l.granted AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
         |   AND c.oid IN (SELECT to_regclass(quote_ident(name)) FROM unnest(string_to_array(${tables.map(_.toLowerCase).mkString(",")}, ',')) name)
         | GROUP BY l.pid, s.state, s.state_change ORDER BY s.state_change""".stripMargin.map(read).list()
  }

  private def read(rs: WrappedResultSet): BlockingSession = BlockingSession(rs.int(1), rs.stringOpt(2), rs.timestampOpt(3).map(_.toInstant), rs.int(4),
    rs.timestampOpt(5).map(_.toInstant), rs.stringOpt(6).toSeq.flatMap(_.split(',')))
}
