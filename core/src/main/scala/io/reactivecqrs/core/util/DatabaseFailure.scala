package io.reactivecqrs.core.util

import java.sql.SQLException

/** Why the database refused work for a reason that is not the work's own: the same work may succeed later (F117, F254,
  * F301). `code` is stable, for tools and tests; `text` says it to an operator. `everything`: the reason holds for any
  * work, so trying other work now is useless; otherwise it may be about this work's rows or statements only. */
sealed abstract class DatabaseFailure(val code: String, val text: String, val everything: Boolean) extends Serializable {
  override def toString: String = code
}

/** The kinds of refusal, by PostgreSQL's SQLState. */
object DatabaseFailure {
  /** No connection was obtained, or it was lost: the server is down, starting, cannot be reached or has no connection left
    * (classes 08 and 57P, 53300), or the pool gave none (its exceptions carry no SQLState). */
  case object NoConnection extends DatabaseFailure("NO_CONNECTION", "it cannot be reached, or has no free connection", everything = true)
  /** The disk is full (53100). */
  case object NoSpace extends DatabaseFailure("NO_SPACE", "it has no disk space left", everything = true)
  /** The server or the session accepts no writes (25006): a standby, or a primary set read-only. */
  case object ReadOnly extends DatabaseFailure("READ_ONLY", "it accepts no writes (a standby, or set read-only)", everything = true)
  /** Too little memory or another resource (the rest of class 53): often one large transaction's own. */
  case object NoResources extends DatabaseFailure("NO_RESOURCES", "it has too few resources for the work, such as memory", everything = false)
  /** The statement ran longer than allowed, or was cancelled (57014 and the rest of class 57). */
  case object Timeout extends DatabaseFailure("TIMEOUT", "a statement ran longer than it may, or was cancelled", everything = false)
  /** A lock held by another session: a lock timeout (55P03) or a deadlock (40P01). */
  case object Locked extends DatabaseFailure("LOCK", "another session holds a lock it needs", everything = false)
  /** The transaction met another one's changes (the rest of class 40). */
  case object Conflict extends DatabaseFailure("CONFLICT", "another transaction changed the same rows", everything = false)

  /** The database's own reason for the failure, here or in a cause; `None` when it is the work's. */
  def of(e: Throwable): Option[DatabaseFailure] = e match {
    case null => None
    case sql: SQLException => ofState(sql.getSQLState)
    case _ => Option(e.getCause).filter(_ ne e).flatMap(of)
  }

  private def ofState(state: String): Option[DatabaseFailure] = state match {
    case null | "53300" => Some(NoConnection)
    case "53100" => Some(NoSpace)
    case "25006" => Some(ReadOnly)
    case "55P03" | "40P01" => Some(Locked)
    case s if s.startsWith("08") || s.startsWith("57P") => Some(NoConnection)
    case s if s.startsWith("57") => Some(Timeout)
    case s if s.startsWith("53") => Some(NoResources)
    case s if s.startsWith("40") => Some(Conflict)
    case _ => None
  }
}
