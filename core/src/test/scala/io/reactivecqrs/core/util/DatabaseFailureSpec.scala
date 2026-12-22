package io.reactivecqrs.core.util

import java.sql.{SQLException, SQLTransientConnectionException}

import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers

// F301: which failures are the database's, and which the work's own.
class DatabaseFailureSpec extends AnyFeatureSpec with Matchers {

  import DatabaseFailure._

  private def kindOf(state: String): Option[DatabaseFailure] = DatabaseFailure.of(new SQLException("refused", state))

  Feature("The database's own failures") {

    Scenario("each SQLState has the kind an operator is told") {
      Seq("08001", "08006", "57P01", "57P03", "53300").map(kindOf).distinct mustBe Seq(Some(NoConnection))
      kindOf("53100") mustBe Some(NoSpace)
      kindOf("25006") mustBe Some(ReadOnly)
      kindOf("53200") mustBe Some(NoResources)
      kindOf("57014") mustBe Some(Timeout)
      Seq("55P03", "40P01").map(kindOf).distinct mustBe Seq(Some(Locked))
      kindOf("40001") mustBe Some(Conflict)
    }

    Scenario("a pool that gives no connection has no SQLState; the failure is found in a cause") {
      DatabaseFailure.of(new SQLTransientConnectionException("no connection within 30000 ms")) mustBe Some(NoConnection)
      DatabaseFailure.of(new RuntimeException("store", new SQLException("refused", "53100"))) mustBe Some(NoSpace)
    }

    Scenario("a constraint, a syntax error and the application's exceptions are the work's own") {
      Seq("23505", "42601", "22001", "25P02", "P0001").map(kindOf).distinct mustBe Seq(None)
      DatabaseFailure.of(new IllegalStateException("broken")) mustBe None
      DatabaseFailure.of(null) mustBe None
    }
  }
}
