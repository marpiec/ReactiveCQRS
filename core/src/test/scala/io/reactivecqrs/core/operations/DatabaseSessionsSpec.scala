package io.reactivecqrs.core.operations

import java.sql.Connection
import java.time.Instant

import io.reactivecqrs.testkit.TestDatabase
import org.scalatest.concurrent.Eventually
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import scalikejdbc._

import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

// O3: which database session holds up the application, on PostgreSQL.
class DatabaseSessionsSpec extends AnyFeatureSpec with Matchers with Eventually {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(10, Seconds), Span(100, Millis))

  TestDatabase.init()
  DB.autoCommit(implicit s => sql"CREATE TABLE operations_locked (id INT)".execute())

  private def transaction[T](run: Connection => T): T = {
    val connection = ConnectionPool.borrow()
    connection.setAutoCommit(false)
    try run(connection) finally { connection.rollback(); connection.setAutoCommit(true); connection.close() }
  }
  private def execute(connection: Connection, statement: String): Unit = { val s = connection.createStatement(); try s.execute(statement) finally s.close() }
  private def pid(connection: Connection): Int = {
    val rs = connection.createStatement().executeQuery("SELECT pg_backend_pid()")
    rs.next()
    rs.getInt(1)
  }

  Feature("Sessions that hold locks") {

    Scenario("the head of a queue is named with its state, how many wait, since when and for which table; who waits in it is not") {
      transaction { holder =>
        execute(holder, "SELECT * FROM operations_locked") // as a report left open does
        val waiting = Seq("LOCK TABLE operations_locked IN ACCESS EXCLUSIVE MODE", "SELECT * FROM operations_locked").map { statement =>
          val waits = Future(transaction(execute(_, statement)))
          Thread.sleep(300)
          waits
        }
        eventually {
          DatabaseSessions.blocking(100.millis) match {
            case Seq(session) =>
              (session.pid, session.state, session.tables) mustBe ((pid(holder), Some("idle in transaction"), Seq("operations_locked")))
              session.waitingSince.get.isBefore(Instant.now) mustBe true
            case other => fail("not one session: " + other)
          }
        }
        DatabaseSessions.blocking(1.hour) mustBe Nil
        DatabaseSessions.holding(Seq("Operations_Locked")).map(s => (s.pid, s.tables)) mustBe Seq((pid(holder), Seq("operations_locked")))
        DatabaseSessions.holding(Seq("no_such_table")) mustBe Nil
        holder.rollback()
        Await.result(Future.sequence(waiting), 10.seconds)
      }
      DatabaseSessions.blocking(0.seconds) mustBe Nil
      DatabaseSessions.holding(Seq("operations_locked")) mustBe Nil
    }
  }
}
