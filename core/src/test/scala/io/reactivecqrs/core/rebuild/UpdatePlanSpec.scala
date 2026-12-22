package io.reactivecqrs.core.rebuild

import java.time.Instant

import io.reactivecqrs.core.rebuild.ProjectionBuilder.BuildPosition
import io.reactivecqrs.testkit.CommonSpec

import scala.concurrent.duration._

// O4: why a projection is built when this code starts, from what the registry has.
class UpdatePlanSpec extends CommonSpec {

  private val contexts = Map("Note" -> 2, "Memo" -> 1)
  private def build(number: Int, version: Int, noteContext: Int = 2, types: Map[String, Boolean] = Map("Note" -> true, "Memo" -> false)) =
    BuildRecord("notes", number, version, "_v" + version, "projection:notes_v" + version, Map("Note" -> noteContext, "Memo" -> 0), BuildPosition.Start, types)
  private def projection(active: Option[BuildRecord], building: Option[BuildRecord] = None) = Some(RegisteredProjection("notes", active, building))
  private def reason(registered: Option[RegisteredProjection], version: Int = 3): Option[BuildReason] = UpdatePlan.reason(registered, version, contexts)

  Feature("O4: the plan of an update") {

    Scenario("a projection is built for the first time, for another version of its own, or not at all") {
      reason(None) mustBe Some(BuildReason.First)
      reason(projection(None)) mustBe Some(BuildReason.First)
      reason(projection(Some(build(1, 2)))) mustBe Some(BuildReason.OtherVersion(2))
      reason(projection(Some(build(1, 3)))) mustBe None
    }

    Scenario("only a change of a context whose states it receives builds it again") {
      reason(projection(Some(build(1, 3, noteContext = 1)))) mustBe Some(BuildReason.ChangedContexts(Seq("Note"), certain = true)) // not Memo: it takes its events only
      Given("a build that does not say what it receives")
      reason(projection(Some(build(1, 3, types = Map.empty)))) mustBe Some(BuildReason.ChangedContexts(Seq("Memo"), certain = false))
    }

    Scenario("a build of this version goes on, one of another version is given up") {
      val serving = build(1, 2)
      reason(projection(Some(serving), Some(build(2, 3)))) mustBe Some(BuildReason.Unfinished(2))
      reason(projection(Some(serving), Some(build(2, 3, noteContext = 1)))) mustBe Some(BuildReason.ChangedContexts(Seq("Note"), certain = true))
      reason(projection(Some(build(1, 3)), Some(build(2, 4)))) mustBe None // a rollback: the build that serves is this version's
      reason(projection(Some(serving), Some(build(2, 4)))) mustBe Some(BuildReason.OtherVersion(2))
      val first = build(1, 2)
      reason(projection(Some(first), Some(first))) mustBe Some(BuildReason.First) // it never finished
    }

    Scenario("the time is estimated from the last build's, and only from one") {
      val last = FinishedBuild("notes", 1, None, 2, records = 1000, workedMillis = 60000, skipped = 0, bytes = 10, Instant.now, Instant.now)
      PlannedBuild("notes", 3, BuildReason.OtherVersion(2), Some(1500), 10, Some(last)).estimate mustBe Some(90.seconds)
      PlannedBuild("notes", 3, BuildReason.OtherVersion(2), Some(1500), 10, None).estimate mustBe None
      PlannedBuild("notes", 3, BuildReason.OtherVersion(2), None, 10, Some(last)).estimate mustBe None
    }
  }
}
