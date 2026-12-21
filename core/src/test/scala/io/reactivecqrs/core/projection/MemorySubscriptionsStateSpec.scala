package io.reactivecqrs.core.projection

import java.time.Instant

import io.reactivecqrs.api.{AggregateType, AggregateVersion}
import io.reactivecqrs.api.id.AggregateId
import org.scalatest.GivenWhenThen
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import scalikejdbc.NoSession

// F14: the in-memory subscriptions state must behave like PostgresSubscriptionsState
class MemorySubscriptionsStateSpec extends AnyFeatureSpec with GivenWhenThen with Matchers {

  private val aggregateId = AggregateId(1)
  private val failedType = AggregateType("Failed")

  Feature("Clearing one subscriber's progress") {
    Scenario("other subscribers keep their progress") {
      Given("two subscribers that both processed version 3 of an aggregate")
      val state = new MemorySubscriptionsState
      Seq("ProjectionA", "ProjectionB").foreach { subscriber =>
        state.newVersion(subscriber, SubscriptionType.EVENTS, aggregateId, AggregateVersion.ZERO, AggregateVersion(3))(NoSession)
      }

      When("the first subscriber's progress is cleared")
      state.clearSubscriptionsInfo("ProjectionA")

      Then("the first starts again from zero and the second keeps its version")
      state.lastVersion("ProjectionA", SubscriptionType.EVENTS, aggregateId) mustBe AggregateVersion.ZERO
      state.lastVersion("ProjectionB", SubscriptionType.EVENTS, aggregateId) mustBe AggregateVersion(3)
    }
  }

  Feature("Failures (D20a)") {
    Scenario("are recorded per subscription, replaced by a later one, and cleared") {
      val state = new MemorySubscriptionsState
      val since = Instant.parse("2026-10-16T10:00:00Z")
      state.recordFailure("Projection", SubscriptionFailure(SubscriptionType.EVENTS, failedType, aggregateId, AggregateVersion(4), "first", since))
      state.recordFailure("Projection", SubscriptionFailure(SubscriptionType.EVENTS, failedType, aggregateId, AggregateVersion(5), "second", since))
      state.recordFailure("Other", SubscriptionFailure(SubscriptionType.EVENTS, failedType, aggregateId, AggregateVersion(1), "other", since))

      state.failures("Projection") mustBe Seq(SubscriptionFailure(SubscriptionType.EVENTS, failedType, aggregateId, AggregateVersion(5), "second", since))

      state.clearFailure("Projection", SubscriptionType.EVENTS, aggregateId)(NoSession)
      state.failures("Projection") mustBe empty
      state.failures("Other").map(_.error) mustBe Seq("other")

      state.clearSubscriptionsInfo("Other")
      state.failures("Other") mustBe empty
    }
  }

  Feature("Advancing a subscription is a compare-and-set") {
    Scenario("a group keeps listener order and advances each existing subscription") {
      val state = new MemorySubscriptionsState
      val ids = Seq(AggregateId(3), AggregateId(1))
      val kind = SubscriptionType.EVENTS
      ids.foreach(id => state.newVersion("Projection", kind, id, AggregateVersion.ZERO, AggregateVersion(1))(NoSession))
      var seen = Vector.empty[AggregateId]
      state.advanceGroup("Projection", ids) { id =>
        seen :+= id
        VersionChange(kind, id, AggregateVersion(1), AggregateVersion(2))
      }(NoSession)
      seen mustBe ids
      ids.foreach(id => state.lastVersion("Projection", kind, id) mustBe AggregateVersion(2))
    }

    Scenario("an update from the expected version is stored without a prior read") {
      val state = new MemorySubscriptionsState
      state.newVersion("Projection", SubscriptionType.AGGREGATES, aggregateId, AggregateVersion.ZERO, AggregateVersion(2))(NoSession)
      state.lastVersion("Projection", SubscriptionType.AGGREGATES, aggregateId) mustBe AggregateVersion(2)
    }

    Scenario("an update from a stale version is rejected") {
      Given("a subscription at version 2")
      val state = new MemorySubscriptionsState
      state.newVersion("Projection", SubscriptionType.AGGREGATES_WITH_EVENTS, aggregateId, AggregateVersion.ZERO, AggregateVersion(2))(NoSession)

      Then("advancing it from version 1 fails and the version stays at 2")
      an[OptimisticLockingFailed] must be thrownBy {
        state.newVersion("Projection", SubscriptionType.AGGREGATES_WITH_EVENTS, aggregateId, AggregateVersion(1), AggregateVersion(3))(NoSession)
      }
      state.lastVersion("Projection", SubscriptionType.AGGREGATES_WITH_EVENTS, aggregateId) mustBe AggregateVersion(2)
    }
  }
}
