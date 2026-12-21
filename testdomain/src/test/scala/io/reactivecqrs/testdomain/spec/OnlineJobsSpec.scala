package io.reactivecqrs.testdomain.spec

import io.mpjsons.MPJsons
import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, SpaceId, UserId}
import io.reactivecqrs.core.cluster.Singletons
import io.reactivecqrs.core.commandhandler.{AggregateCommandBusActor, PostgresCommandResponseState}
import io.reactivecqrs.core.documentstore.{NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.eventbus.EventsBusActor
import io.reactivecqrs.core.eventbus.EventsBusActor.RegisterSubscribers
import io.reactivecqrs.core.eventstore.PostgresEventStoreState
import io.reactivecqrs.core.jobs.OnlineJobs._
import io.reactivecqrs.core.jobs.{OnlineJobs, OnlineJobsSettings}
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.ProjectionBuilder.BuilderSettings
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._
import io.reactivecqrs.core.rebuild._
import io.reactivecqrs.core.types.PostgresTypesNamesState
import io.reactivecqrs.core.uid.{PostgresUidGenerator, UidGeneratorActor}
import io.reactivecqrs.testkit.{CommonSpec, TestDatabase}
import org.apache.pekko.actor.{ActorRef, Props}
import scalikejdbc._

import scala.concurrent.duration._

// CR-3, D91: the online jobs run in the background inside the application, in order, resume after a stop, and the hold
// of full builds follows them.
class OnlineJobsSpec extends CommonSpec {

  TestDatabase.init()

  private val mpjsons = new MPJsons
  private val userId = UserId(1)
  private var nodes = 0

  private class Installation {
    val typesNames = new PostgresTypesNamesState().initSchema()
    val eventStore = new PostgresEventStoreState(mpjsons, typesNames).initSchema()
    val subscriptions = new PostgresSubscriptionsState(typesNames).initSchema()
    val responses = new PostgresCommandResponseState(mpjsons, typesNames).initSchema()
    val registry = new PostgresProjectionRegistry().initSchema()
    val uidGenerator: ActorRef = system.actorOf(Props(new UidGeneratorActor(
      new PostgresUidGenerator("aggregates_uids_seq"), new PostgresUidGenerator("commands_uids_seq"), new PostgresUidGenerator("sagas_uids_seq"))))

    /** As a large store just upgraded: the indexes are not built, two aggregates have no space. */
    def needsTheJobs(withoutSpace: Seq[AggregateId]): Unit = DB.autoCommit { implicit session =>
      // 0.12's tables, which 1.0 does not use
      sql"CREATE TABLE IF NOT EXISTS event_bus (id BIGINT)".execute()
      sql"CREATE TABLE IF NOT EXISTS events_to_route (id BIGINT)".execute()
      sql"CREATE SEQUENCE IF NOT EXISTS event_bus_seq".execute()
      sql"CREATE SEQUENCE IF NOT EXISTS events_to_route_seq".execute()
      sql"DROP INDEX IF EXISTS events_aggregate_version_uidx".execute()
      sql"DROP INDEX IF EXISTS aggregates_own_type_idx".execute()
      sql"DROP INDEX IF EXISTS aggregates_space_id_idx".execute()
      withoutSpace.foreach(id => sql"UPDATE aggregates SET space_id = -1 WHERE id = ${id.asLong}".update())
    }

    class Node(version: Int, hold: Option[BuildHold]) {
      nodes += 1
      val bus: ActorRef = system.actorOf(Props(new EventsBusActor()), "jobs-bus-" + nodes)
      val notes: ActorRef = system.actorOf(AggregateCommandBusActor(new BuildNoteContext, uidGenerator, eventStore, responses, bus))
      val projections = new Projections(system, ProjectionsSettings(eventStore, subscriptions, registry, Seq(new BuildNoteContext),
        BuilderSettings(pageSize = 20, chunkEvents = 10), restartAfter = 1.second, holdBuilds = hold))
      val supervisor: ActorRef = projections.start[ManagedNotes]("jobs-notes", version, "jobs-notes-" + nodes) { build =>
        new ManagedNotes(subscriptions, new PostgresDocumentStore[NoteLines](build.documentStore("jobs_notes"), mpjsons, new NoopDocumentStoreCache),
          shout = version > 1)
      }
      bus ! RegisterSubscribers(Seq(supervisor))

      def create(title: String, lines: String*): AggregateId = {
        val id = notes.askFor[CustomCommandResponse[_]](CreateBuildNote(userId, title, 0)).asInstanceOf[SuccessResponse].aggregateId
        lines.zipWithIndex.foreach { case (line, i) => notes.askFor[CustomCommandResponse[_]](AddBuildNoteLine(userId, id, AggregateVersion(i + 1), line)) }
        id
      }
      def stop(): Unit = {
        Singletons.stop(system, supervisor)
        Seq(bus, notes).foreach(system.stop)
      }
    }

    /** Version 1 built over notes; then the store needs the jobs, and version 2 starts with its full build held. */
    def heldBuild(notes: Int = 3): (Node, Seq[AggregateId]) = {
      val first = new Node(1, None)
      val ids = (1 to notes).map(i => first.create("note " + i, "line"))
      awaitAssert(builds(first.supervisor).building mustBe None, 60.seconds, 100.millis)
      first.stop()
      needsTheJobs(ids.take(2))
      val second = new Node(2, Some(BuildHold.untilStoreReady(eventStore, checkEvery = 300.millis)))
      awaitAssert(builds(second.supervisor).heldBy.isDefined mustBe true, 10.seconds, 100.millis)
      (second, ids)
    }

    def runner(settings: OnlineJobsSettings = OnlineJobsSettings(eventStore, checkEvery = 300.millis)): ActorRef = {
      nodes += 1
      OnlineJobs.start(system, settings, "online-jobs-" + nodes)
    }
  }

  private def builds(supervisor: ActorRef): Builds = supervisor.askFor[Builds](GetBuilds, 5.seconds)
  private def jobs(runner: ActorRef): OnlineJobsStatus = runner.askFor[OnlineJobsStatus](GetOnlineJobsStatus, 5.seconds)
  private def stateOf(runner: ActorRef): Seq[(String, String)] = jobs(runner).jobs.map(j => j.name -> j.state.toString)
  private def switchedTo(supervisor: ActorRef, build: Int): Unit =
    awaitAssert(builds(supervisor).active.map(_.number) mustBe Some(build), 60.seconds, 200.millis)

  Feature("The online jobs, run in the background (CR-3)") {

    Scenario("a store that needs every job gets them in order, and the held build then runs") {
      TestDatabase.inSchema("online_jobs_all") {
        val installation = new Installation
        import installation._
        val (node, ids) = heldBuild()
        eventStore.buildReadiness().ready mustBe false

        When("the runner starts")
        val jobsRunner = runner()

        Then("the indexes and the spaces are done, in that order, with what they did")
        awaitAssert(stateOf(jobsRunner) mustBe Seq(Indexes -> "Done", Spaces -> "Done", Leftovers -> "Done"), 60.seconds, 200.millis)
        val status = jobs(jobsRunner)
        val Seq(indexes, spaces, leftovers) = status.jobs: @unchecked
        indexes.finished.get.isAfter(spaces.started.get) mustBe false
        (spaces.counts("filled"), spaces.counts("left")) mustBe ((2L, 0L))

        And("0.12's tables that 1.0 does not use are dropped, last (F360)")
        leftovers.counts("dropped") mustBe 4L
        spaces.finished.get.isAfter(leftovers.started.get) mustBe false
        DB.readOnly { implicit s =>
          Seq("event_bus", "events_to_route", "event_bus_seq", "events_to_route_seq").map(n => sql"SELECT to_regclass($n) IS NOT NULL".map(_.boolean(1)).single().get)
        } mustBe Seq(false, false, false, false)
        awaitAssert(jobs(jobsRunner).readiness.exists(_.ready) mustBe true, 5.seconds)

        And("the hold is over: the build of version 2 runs and switches")
        switchedTo(node.supervisor, 2)
        node.supervisor.askFor[Option[NoteLines]](GetNoteLines(ids.head), 5.seconds) mustBe Some(NoteLines("note 1", Vector("LINE")))
        Singletons.stop(system, jobsRunner)
        node.stop()
      }
    }

    Scenario("a failed job keeps the builds held and says why; the operator's override releases them") {
      TestDatabase.inSchema("online_jobs_failed") {
        val installation = new Installation
        import installation._
        val (node, _) = heldBuild()

        Given("an object of the name of an index the job drops, which fails the index job")
        DB.autoCommit(implicit s => sql"CREATE TABLE aggregates_space_idx (n INT)".execute())
        val jobsRunner = runner()

        Then("the index job fails, the others run, and the build stays held, saying why")
        awaitAssert(stateOf(jobsRunner) mustBe Seq(Indexes -> "Failed", Spaces -> "Done", Leftovers -> "Done"), 60.seconds, 200.millis)
        jobs(jobsRunner).jobs.head.detail.getOrElse("") must include("SQLState")
        awaitAssert(builds(node.supervisor).heldBy.getOrElse("") must include("the online job indexes failed"), 10.seconds, 100.millis)
        builds(node.supervisor).active.map(_.number) mustBe Some(1)

        When("an operator releases the hold")
        eventStore.releaseBuildHold()

        Then("the build runs and switches, although the store is not ready")
        switchedTo(node.supervisor, 2)
        eventStore.buildReadiness().ready mustBe false
        jobs(jobsRunner).buildHoldReleased mustBe true

        And("once the cause is gone, the failed job runs again on request")
        DB.autoCommit(implicit s => sql"DROP TABLE aggregates_space_idx".execute())
        jobsRunner.askFor[OnlineJobsStatus](RetryOnlineJobs)
        awaitAssert(stateOf(jobsRunner).head mustBe (Indexes -> "Done"), 60.seconds, 200.millis)
        eventStore.buildReadiness().ready mustBe true
        Singletons.stop(system, jobsRunner)
        node.stop()
      }
    }

    Scenario("F357 a run that cannot get to the jobs says why, and takes the failed job up again once it can") {
      TestDatabase.inSchema("online_jobs_run_fails") {
        val installation = new Installation
        import installation._
        val (node, _) = heldBuild()

        Given("a failed index job whose cause is gone, and a store whose saved jobs cannot be read")
        DB.autoCommit(implicit s => sql"CREATE TABLE aggregates_space_idx (n INT)".execute())
        val before = runner()
        awaitAssert(stateOf(before) mustBe Seq(Indexes -> "Failed", Spaces -> "Done", Leftovers -> "Done"), 60.seconds, 200.millis)
        Singletons.stop(system, before)
        DB.autoCommit { implicit s =>
          sql"DROP TABLE aggregates_space_idx".execute()
          sql"ALTER TABLE online_jobs RENAME TO online_jobs_away".execute()
        }

        When("a runner starts")
        val jobsRunner = runner()

        Then("its jobs wait, saying that the run failed and with what")
        awaitAssert(jobs(jobsRunner).jobs.map(_.detail.getOrElse("")).foreach(_ must include("the jobs could not run")), 10.seconds, 100.millis)
        stateOf(jobsRunner).map(_._2).toSet mustBe Set("Waiting")

        When("the store can be read again")
        DB.autoCommit(implicit s => sql"ALTER TABLE online_jobs_away RENAME TO online_jobs".execute())

        Then("the failed job runs again, as at any start, and the held build runs")
        awaitAssert(stateOf(jobsRunner) mustBe Seq(Indexes -> "Done", Spaces -> "Done", Leftovers -> "Done"), 60.seconds, 200.millis)
        switchedTo(node.supervisor, 2)
        Singletons.stop(system, jobsRunner)
        node.stop()
      }
    }

    Scenario("F357 a job done with something left runs again on request, not at each start") {
      TestDatabase.inSchema("online_jobs_left") {
        val installation = new Installation
        import installation._

        Given("an aggregate without a space, which nothing can place yet")
        val node = new Node(1, None)
        val lost = node.notes.askFor[CustomCommandResponse[_]](CreateBuildNote(userId, "lost", 7)).asInstanceOf[SuccessResponse].aggregateId
        DB.autoCommit { implicit s => // as an old row whose first event does not know its space
          sql"""UPDATE events SET event = replace(event, '"space":7', '"space":-1') WHERE aggregate_id = ${lost.asLong} AND version = 1""".update() mustBe 1
          sql"UPDATE aggregates SET space_id = -1 WHERE id = ${lost.asLong}".update() mustBe 1
        }
        @volatile var known = false
        val settings = OnlineJobsSettings(eventStore, spaceOf = (_, _, _) => if (known) Some(SpaceId(5)) else None, checkEvery = 300.millis)
        val first = runner(settings)

        Then("the spaces job is done, and says what it left")
        awaitAssert(stateOf(first) mustBe Seq(Indexes -> "Done", Spaces -> "Done", Leftovers -> "Done"), 60.seconds, 200.millis)
        val spaces = jobs(first).jobs(1)
        (spaces.counts("filled"), spaces.counts("left")) mustBe ((0L, 1L))
        spaces.detail.getOrElse("") must include(lost.asLong.toString)
        Singletons.stop(system, first)

        When("the application can place it, and starts again")
        known = true
        val second = runner(settings)

        Then("the job is not run again by itself")
        awaitAssert(stateOf(second) mustBe Seq(Indexes -> "Done", Spaces -> "Done", Leftovers -> "Done"), 60.seconds, 200.millis)
        jobs(second).jobs(1).counts("left") mustBe 1L

        When("the operator asks for the jobs again")
        second.askFor[OnlineJobsStatus](RetryOnlineJobs)

        Then("it runs again and leaves nothing")
        awaitAssert({
          val again = jobs(second).jobs(1)
          (again.state.toString, again.counts("filled"), again.counts("left"), again.detail) mustBe (("Done", 1L, 0L, None))
        }, 60.seconds, 200.millis)
        Singletons.stop(system, second)
        node.stop()
      }
    }
  }
}
