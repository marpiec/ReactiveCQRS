package io.reactivecqrs.core.operations

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import io.reactivecqrs.api.{AggregateType, AggregateVersion}
import io.reactivecqrs.api.id.AggregateId
import io.reactivecqrs.core.delivery.OutboxPollerActor.{GetOutboxStatus, OutboxStatus, OutboxUnread}
import io.reactivecqrs.core.eventbus.EventsBusActor.{DeliveryStatus, GetDeliveryStatus}
import io.reactivecqrs.core.eventstore._
import io.reactivecqrs.core.jobs.OnlineJobState
import io.reactivecqrs.core.jobs.OnlineJobs.{GetOnlineJobsStatus, OnlineJobStatus, OnlineJobsStatus}
import io.reactivecqrs.core.operations.Operations.GetProblems
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.ProjectionBuilder.{BuildStatus, GetBuildStatus}
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._
import io.reactivecqrs.core.rebuild.BuildRecord
import io.reactivecqrs.core.rebuild.ProjectionBuilder.BuildPosition
import io.reactivecqrs.testkit.CommonSpec
import org.apache.pekko.actor.{Actor, ActorRef, Props}

import scala.concurrent.duration._

/** Answers each question it has an answer to. */
class Answering(answers: Map[Any, Any]) extends Actor {
  override def receive: Receive = { case question if answers.contains(question) => sender() ! answers(question) }
}

// O2, O3, O5: one answer to what is wrong, from every source, with what the operator can do about each problem.
class OperationsSpec extends CommonSpec {

  private val noteType = AggregateType("io.reactivecqrs.core.operations.Note")
  private val since = Instant.parse("2026-12-21T10:00:00Z")
  private val count = new AtomicInteger()

  private def answering(name: String)(answers: (Any, Any)*): ActorRef = system.actorOf(Props(new Answering(answers.toMap)), name)
  private def busOf(status: DeliveryStatus = DeliveryStatus(0, Nil, Nil)): ActorRef = answering("bus" + count.incrementAndGet())(GetDeliveryStatus -> status)

  private def failure(id: Long, version: Int, error: String): SubscriptionFailure =
    SubscriptionFailure(SubscriptionType.EVENTS, noteType, AggregateId(id), AggregateVersion(version), error, since)
  private def projection(name: String, failures: SubscriptionFailure*): ProjectionStatus = ProjectionStatus(name, failures, Nil, Nil, failures.size)

  private def record(name: String, number: Int): BuildRecord = BuildRecord(name, number, number, "_v" + number, "projection:" + name + "_v" + number, Map.empty, BuildPosition.Start)
  private def serving(name: String): Builds = Builds(name, Some(record(name, 1)), None, caughtUp = false)
  private def building(name: String): Builds = Builds(name, Some(record(name, 1)), Some(record(name, 2)), caughtUp = false)

  private def managed(name: String, builds: Builds, status: BuildStatus = BuildStatus.NoBuild, serves: Option[ProjectionStatus] = None,
                      inBuild: Option[ProjectionStatus] = None): ActorRef =
    answering(name)(GetBuilds -> builds, GetBuildStatus -> status, GetProjectionStatus -> serves.getOrElse(projection(name)),
      ToBuildInProgress(GetProjectionStatus) -> inBuild.getOrElse(projection(name)))

  private object NoSessions extends DatabaseSessions {
    override def blocking(atLeast: FiniteDuration): Seq[BlockingSession] = Nil
    override def holding(tables: Seq[String]): Seq[BlockingSession] = Nil
  }

  private def problems(managed: Seq[ActorRef], unmanaged: Seq[ActorRef] = Nil, bus: ActorRef = busOf(), poller: Option[ActorRef] = None,
                       jobs: Option[ActorRef] = None, store: Option[EventStoreState] = None, sessions: DatabaseSessions = NoSessions): Problems = {
    val operations = Operations.start(system, OperationsSources(bus, () => managed, () => unmanaged, poller, jobs, store, sessions, answerWithin = 1.second),
      "operations" + count.incrementAndGet())
    operations.askFor[Problems](GetProblems)
  }

  Feature("One answer to what is wrong") {

    Scenario("O2 when every source answers and nothing is wrong, the list is empty, and the node is named") {
      val answer = problems(managed = Seq(managed("quiet", serving("quiet"))), unmanaged = Seq(answering("plain")(GetProjectionStatus -> projection("plain"))),
        poller = Some(answering("poller")(GetOutboxStatus -> OutboxStatus(3, Nil))))
      answer.problems mustBe Nil
      answer.nodes.map(n => (n.name, n.answered)) mustBe Seq((answer.answeredBy, true))
    }

    Scenario("O2 a record that stops several read models is one problem, naming them, and one in a build says so") {
      val gap = "versions from 26 to 27 are missing from the store"
      val answer = problems(managed = Seq(
        managed("tasks", building("tasks"), BuildStatus("Bulk", 1, 1, 0, 0, 0, lastProgressAt = Some(Instant.now)), Some(projection("tasks", failure(7, 26, gap))),
          Some(projection("tasks", failure(7, 26, gap)))),
        managed("search", serving("search"), serves = Some(projection("search", failure(7, 26, gap), failure(8, 1, "bad  text\n here"))))))
      answer.problems.map(p => (p.code, p.subject, p.affects)) mustBe Seq(
        (ProblemCode.RecordHasAGap, "Note 7", Seq(Affected("tasks"), Affected("tasks", inBuild = true), Affected("search"))),
        (ProblemCode.RecordFails, "Note 8", Seq(Affected("search"))))
      answer.problems.head.actions mustBe Seq(ProblemAction.SkipGap, ProblemAction.Retry)
      answer.problems.head.record mustBe Some(ProblemRecord(noteType.typeName, AggregateId(7), Some(AggregateVersion(26))))
      answer.problems(1).cause mustBe "bad text here"
      answer.problems.flatMap(_.since) mustBe Seq(since, since)
    }

    Scenario("O2 more failing records than an answer lists are counted") {
      val status = projection("tasks", failure(1, 1, "a")).copy(failuresTotal = 250)
      problems(managed = Seq(managed("tasks-many", serving("tasks-many"), serves = Some(status)))).problems.find(_.code == ProblemCode.MoreRecords).get.cause must
        startWith("249 more records fail")
    }

    Scenario("O2, C8 the database that refuses several read models is one problem, the most urgent, and no skip is offered") {
      def refused(name: String) = projection(name).copy(databaseFailure = Some(DatabaseWait("NO_SPACE", "it has no disk space left", "could not extend file", since, 4)))
      val answer = problems(managed = Seq(managed("a", serving("a"), serves = Some(refused("a"))), managed("b", serving("b"), serves = Some(refused("b"))),
        managed("c", serving("c"), serves = Some(projection("c", failure(1, 1, "broken"))))))
      answer.problems.map(p => (p.code, p.affects.map(_.name))) mustBe Seq((ProblemCode.DatabaseNoSpace, Seq("a", "b")), (ProblemCode.RecordFails, Seq("c")))
      answer.problems.head.actions mustBe Seq(ProblemAction.CheckDatabase)
    }

    Scenario("O1, O2 what a build waits for is a problem only when someone has to know") {
      def waiting(name: String, wait: BuildWait) = managed(name, building(name).copy(waitsFor = Some(wait), waitsSince = Some(since)), BuildStatus("Waiting", 0, 0, 0, 0, 0))
      problems(managed = Seq(waiting("w-turn", BuildWait.Turn), waiting("w-records", BuildWait.FailedRecords(1, 0, None)),
        waiting("w-part", BuildWait.TargetedRebuilds(1, None)))).problems mustBe Nil
      problems(managed = Seq(waiting("w-hold1", BuildWait.Hold("the index is missing")), waiting("w-hold2", BuildWait.Hold("the index is missing")),
        waiting("w-bus", BuildWait.BusConfirmation(Seq("10.0.0.1:7355"))), waiting("w-registry", BuildWait.ChangedRegistry),
        waiting("w-context", BuildWait.MissingContext(Seq(noteType.typeName))), waiting("w-reset", BuildWait.TargetedRebuilds(1, Some("no")))))
        .problems.map(p => (p.code, p.affects.map(_.name))) mustBe Seq((ProblemCode.RegistryChanged, Seq("w-registry")), (ProblemCode.BuildLacksContext, Seq("w-context")),
        (ProblemCode.BuildWaitsForBus, Seq("w-bus")), (ProblemCode.PartRebuildFails, Seq("w-reset")), (ProblemCode.BuildHeld, Seq("w-hold1", "w-hold2")))
    }

    Scenario("O2 a build that fails, one refused by the database, one that stands still and one that moves") {
      def status(progress: Instant, retrying: Option[String] = None, kind: Option[String] = None) =
        BuildStatus("Bulk", 5, 5, 0, 0, 0, lastProgressAt = Some(progress), retrying = retrying, retryingSince = retrying.map(_ => since), retryingKind = kind)
      val answer = problems(managed = Seq(
        managed("b-fails", building("b-fails"), status(since, Some("chunk 4 failed"))),
        managed("b-lock", building("b-lock"), status(since, Some("chunk 5 waits"), Some("LOCK"))),
        managed("b-still", building("b-still"), status(Instant.now.minusSeconds(600))),
        managed("b-moves", building("b-moves"), status(Instant.now))))
      answer.problems.map(p => (p.code, p.affects.map(_.name))) mustBe Seq((ProblemCode.BuildFails, Seq("b-fails")), (ProblemCode.DatabaseLock, Seq("b-lock")),
        (ProblemCode.BuildStandsStill, Seq("b-still")))
    }

    Scenario("F405 a read model that could not forget what was deleted for good is to be built again, not reported as a failing build") {
      val stale = managed("carts", serving("carts").copy(activeWork = Some(ActiveWork.ReplacementRequired("it has to be built again"))))
      val found = problems(Seq(stale)).problems
      found mustBe Seq(Problem(ProblemCode.ReadModelNeedsRebuild, "carts", "it has to be built again", affects = Seq(Affected("carts"))))
      found.head.actions mustBe Seq(ProblemAction.Rebuild)
    }

    Scenario("O2 a projection that does not start is down, and one that does not answer is said to be silent, since the first time") {
      val down = answering("down")(GetBuildStatus -> BuildStatus("Starting", 0, 0, 0, 0, 0, retrying = Some("its builds could not be read"), retryingSince = Some(since)))
      val asked = Seq(down, answering("mute-proxy")())
      val operations = Operations.start(system, OperationsSources(busOf(), () => asked, sessions = NoSessions, answerWithin = 300.millis), "operations-down")
      val first = operations.askFor[Problems](GetProblems)
      first.problems.map(p => (p.code, p.subject)) mustBe Seq((ProblemCode.ReadModelDown, "down"), (ProblemCode.NoAnswer, "mute"))
      operations.askFor[Problems](GetProblems).problems.last.since mustBe first.problems.last.since
    }

    Scenario("O1, O3 tables that a lock keeps are listed with the session that holds it, those of no one with why") {
      val sessions = new DatabaseSessions {
        override def blocking(atLeast: FiniteDuration): Seq[BlockingSession] = Seq(BlockingSession(41, None, None, 2, Some(Instant.now.minusSeconds(180)), Seq("events")))
        override def holding(tables: Seq[String]): Seq[BlockingSession] =
          if (tables == Seq("projection_x_v1")) Seq(BlockingSession(42, Some("idle in transaction"), Some(Instant.now.minusSeconds(7300)), 0, None, tables)) else Nil
      }
      val left = Seq(NotDropped(Some(1), Seq("projection_x_v1"), 5L << 20, StaysBecause.DropFailed("canceling statement due to lock timeout", Some("LOCK")), since),
        NotDropped(None, Seq("projection_x"), 1L << 31, StaysBecause.NotKnownAsIts("it holds rows"), since))
      val answer = problems(managed = Seq(managed("tables", serving("tables").copy(notDropped = left))), sessions = sessions)
      answer.problems.map(p => (p.code, p.cause)) mustBe Seq(
        (ProblemCode.DatabaseLock, "database session 41, whose state the application's database user may not see, holds a lock on events that 2 sessions wait for, the longest for 3 min"),
        (ProblemCode.TablesNotDropped, "projection_x_v1 (5 MB) could not be dropped: database session 42, idle in transaction for 2 h, holds a lock on projection_x_v1"),
        (ProblemCode.TablesOfNoOne, "projection_x (2 GB) are named as its tables, but nothing shows that they are: it holds rows"))
    }

    Scenario("O2 the bus, the outbox, the online jobs and the records that cannot be restored") {
      val store = new MemoryEventStoreState {
        override def restoreFailures(filter: RestoreFailureFilter, limit: Int): Seq[RestoreFailure] =
          if (filter.source.contains(RestoreFailureSource.Owner)) Seq(5L, 6L).map(id => RestoreFailure(AggregateId(id), noteType, None, Some(AggregateVersion(2)), None,
            "java.lang.IllegalStateException", "no such field", RestoreFailureSource.Owner, since, since, 1, None)) else Nil
      }
      val waiting = WaitingInOutbox(noteType, AggregateId(9), AggregateVersion(1), since)
      val answer = problems(managed = Seq(managed("reads", serving("reads"), serves = Some(projection("reads", failure(5, 2, "the aggregate cannot be restored"))))),
        bus = busOf(DeliveryStatus(0, Nil, Seq("gone"), held = 20, behind = Map("slow" -> 12))),
        poller = Some(answering("poller2")(GetOutboxStatus -> OutboxStatus(8, Seq(waiting), 2))),
        jobs = Some(answering("jobs")(GetOnlineJobsStatus -> OnlineJobsStatus(Seq(OnlineJobStatus("indexes", OnlineJobState.Failed, Some("disk"), Map.empty, None, Some(since)),
          OnlineJobStatus("spaces", OnlineJobState.Done, Some("3 left"), Map.empty, None, None), OnlineJobStatus("leftovers", OnlineJobState.Running, None, Map.empty, None, None)),
          buildHoldReleased = false, None))),
        store = Some(store))
      answer.problems.map(p => (p.code, p.subject)) mustBe Seq((ProblemCode.SubscriberStopped, "gone"), (ProblemCode.OnlineJobFailed, "indexes"),
        (ProblemCode.RecordFails, "Note 5"), (ProblemCode.EventsUndelivered, "outbox"), (ProblemCode.SubscriberBehind, "slow"),
        (ProblemCode.RecordNotRestored, "Note 6"), // record 5 is listed once, as what it stops
        (ProblemCode.OnlineJobLeftSome, "spaces"))
      answer.problems.head.node mustBe Some(answer.answeredBy)
    }

    Scenario("O2 a database that does not answer delays an answer by the limit once, and takes one thread, however often it is asked") {
      val asked = new AtomicInteger()
      val goOn = new java.util.concurrent.CountDownLatch(1)
      val stuck = new DatabaseSessions {
        override def blocking(atLeast: FiniteDuration): Seq[BlockingSession] = { asked.incrementAndGet(); goOn.await(); Nil }
        override def holding(tables: Seq[String]): Seq[BlockingSession] = Nil
      }
      val operations = Operations.start(system, OperationsSources(busOf(), () => Nil, sessions = stuck, answerWithin = 300.millis), "operations-stuck")
      (1 to 3).foreach(_ => operations.askFor[Problems](GetProblems, 2.seconds).problems.map(_.code) mustBe Seq(ProblemCode.NoAnswer))
      asked.get mustBe 1
      goOn.countDown()
      awaitAssert(operations.askFor[Problems](GetProblems, 2.seconds).problems mustBe Nil, 5.seconds)
    }

    Scenario("F398 a read on a connection that never answers is given up, and the database read again") {
      val asked = new AtomicInteger()
      val never = new java.util.concurrent.CountDownLatch(1)
      val dead = new DatabaseSessions {
        override def blocking(atLeast: FiniteDuration): Seq[BlockingSession] = { if (asked.incrementAndGet() == 1) never.await(); Nil }
        override def holding(tables: Seq[String]): Seq[BlockingSession] = Nil
      }
      val operations = Operations.start(system, OperationsSources(busOf(), () => Nil, sessions = dead, answerWithin = 200.millis, readTimeout = 1.second), "operations-dead")
      operations.askFor[Problems](GetProblems, 2.seconds).problems.map(_.code) mustBe Seq(ProblemCode.NoAnswer)
      awaitAssert(operations.askFor[Problems](GetProblems, 2.seconds).problems mustBe Nil, 5.seconds)
      asked.get must be >= 2
      never.countDown()
    }

    Scenario("F383 an outbox that cannot be read is a problem of the database") {
      def outbox(kind: Option[String]) = Some(answering("unread" + count.incrementAndGet())(GetOutboxStatus -> OutboxStatus(0, Nil, 0, Some(OutboxUnread("no space left on device", since, kind)))))
      problems(managed = Nil, poller = outbox(Some("NO_SPACE"))).problems.map(p => (p.code, p.subject, p.since)) mustBe
        Seq((ProblemCode.DatabaseNoSpace, "database", Some(since)))
      problems(managed = Nil, poller = outbox(None)).problems.map(_.code) mustBe Seq(ProblemCode.DatabaseOther)
    }

    Scenario("F384 who keeps a table is asked beside the other questions, in one thread, however often") {
      val asked = new AtomicInteger()
      val goOn = new java.util.concurrent.CountDownLatch(1)
      val stuck = new DatabaseSessions {
        override def blocking(atLeast: FiniteDuration): Seq[BlockingSession] = Nil
        override def holding(tables: Seq[String]): Seq[BlockingSession] = { asked.incrementAndGet(); goOn.await(); Nil }
      }
      val left = Seq(1, 2).map(b => NotDropped(Some(b), Seq("projection_k_v" + b), 5L << 20, StaysBecause.DropFailed("lock timeout", Some("LOCK")), since))
      // its projection answers what it is asked but the status of what serves
      val kept = answering("kept")(GetBuilds -> serving("kept").copy(notDropped = left), GetBuildStatus -> BuildStatus.NoBuild)
      val operations = Operations.start(system, OperationsSources(busOf(), () => Seq(kept), sessions = stuck, answerWithin = 1.second), "operations-kept")
      (1 to 2).foreach { _ =>
        val start = System.nanoTime()
        operations.askFor[Problems](GetProblems, 5.seconds).problems.map(p => (p.code, p.subject)) mustBe Seq((ProblemCode.NoAnswer, "kept"),
          (ProblemCode.TablesNotDropped, "kept"), (ProblemCode.TablesNotDropped, "kept"))
        (System.nanoTime() - start) / 1000000 must be < 1700L // both wait 1 s, at once
      }
      asked.get mustBe 1
      goOn.countDown()
    }

    Scenario("every code is listed, and its name is its own") {
      ProblemCode.all.map(_.name).distinct.size mustBe ProblemCode.all.size
      Seq("NO_CONNECTION", "NO_SPACE", "READ_ONLY", "NO_RESOURCES", "TIMEOUT", "LOCK", "CONFLICT").map(ProblemCode.ofDatabase(_).name.stripPrefix("DATABASE_")) mustBe
        Seq("NO_CONNECTION", "NO_SPACE", "READ_ONLY", "NO_RESOURCES", "TIMEOUT", "LOCK", "CONFLICT")
    }
  }
}
