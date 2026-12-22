package io.reactivecqrs.core.rebuild

import io.reactivecqrs.core.rebuild.ProjectionBuilder.BuildPosition
import io.reactivecqrs.testkit.TestDatabase
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import scalikejdbc._

// D57, D70, F94: builds of projections, the switch in one update, and what a build leaves to drop.
class ProjectionRegistrySpec extends AnyFeatureSpec with Matchers {

  TestDatabase.init()

  private val postgres = new PostgresProjectionRegistry().initSchema()
  private def newName(): String = "registry-" + System.nanoTime()

  Feature("Upgrading a legacy object registry") {
    Scenario("ownership is enforced without the index and ambiguous legacy claims do not prevent startup") {
      val (a, b) = (newName(), newName())
      DB.autoCommit { implicit s =>
        sql"DROP INDEX IF EXISTS projection_build_objects_owner_idx".execute()
        sql"CREATE TABLE registry_shared_v1 (id int)".execute()
        sql"INSERT INTO registry_shared_v1 VALUES (7)".update()
        sql"INSERT INTO projection_build_objects VALUES ($a, 1, 'Registry_Shared_v1', false)".update()
      }
      try {
        val claim = scala.util.Try(postgres.recordObject(b, 2, "registry_shared_v1", sequence = false, fresh = true))
        DB.autoCommit { implicit s =>
          sql"INSERT INTO projection_build_objects VALUES ($b, 2, 'registry_shared_v1', false) ON CONFLICT DO NOTHING".update()
        }
        new PostgresProjectionRegistry().initSchema()
        claim.isFailure mustBe true
        val gate = new java.util.concurrent.CyclicBarrier(2)
        val pool = java.util.concurrent.Executors.newFixedThreadPool(2)
        try {
          val claims = Seq(a -> "Registry_Race", b -> "registry_race").map { case (owner, table) =>
            pool.submit(new java.util.concurrent.Callable[Boolean] {
              def call(): Boolean = {
                gate.await(5, java.util.concurrent.TimeUnit.SECONDS)
                try {
                  postgres.recordObject(owner, 2, table, sequence = false)
                  true
                } catch { case _: IllegalStateException => false }
              }
            })
          }
          claims.count(_.get(10, java.util.concurrent.TimeUnit.SECONDS)) mustBe 1
        } finally pool.shutdownNow()
        postgres.drop(b, 2)
        DB.readOnly { implicit s => sql"SELECT id FROM registry_shared_v1".map(_.int(1)).single().get } mustBe 7
      } finally {
        DB.autoCommit { implicit s =>
          sql"DELETE FROM projection_build_objects WHERE name IN ($a, $b)".update()
          sql"DROP TABLE IF EXISTS registry_shared_v1".execute()
        }
        postgres.initSchema()
      }
    }
  }

  for ((store, registry) <- Seq("PostgreSQL" -> (() => postgres), "memory" -> (() => new MemoryProjectionRegistry))) {

    Feature("Builds of a projection, in " + store) {

      Scenario("the same owner may repeat a claim and a conflict names both owners") {
        val (r, a, b) = (registry(), newName(), newName())
        r.recordObject(a, 1, "Registry_Claim", sequence = true)
        r.recordObject(a, 1, "registry_claim", sequence = true)
        val error = intercept[IllegalStateException](r.recordObject(b, 2, "registry_claim", sequence = false))
        error.getMessage must include(a)
        error.getMessage must include(b)
      }

      Scenario("the first build serves while it is built, and a switch makes it the active build only") {
        val (r, name) = (registry(), newName())
        val first = r.startBuild(name, 3, Map("Note" -> 1))
        (first.number, first.suffix, first.subscriber) mustBe ((1, "_v3", "projection:" + name + "_v3"))
        r.projection(name).map(p => (p.active.map(_.number), p.building.map(_.number))) mustBe Some((Some(1), Some(1)))

        r.switch(name, 1) mustBe true
        r.projection(name).map(p => (p.active.map(_.number), p.building)) mustBe Some((Some(1), None))
        r.switch(name, 1) mustBe false
      }

      Scenario("a later build is numbered on, named by its version, and replaces the active one in one switch") {
        val (r, name) = (registry(), newName())
        r.startBuild(name, 1, Map.empty)
        r.switch(name, 1)
        val again = r.startBuild(name, 1, Map("Note" -> 2)) // the same version, built again (D63)
        (again.number, again.suffix, again.contexts) mustBe ((2, "_v1_b2", Map("Note" -> 2)))
        an[IllegalStateException] must be thrownBy r.startBuild(name, 2, Map.empty)

        r.switch(name, 2) mustBe true
        r.projection(name).flatMap(_.active.map(_.number)) mustBe Some(2)
        r.startBuild(name, 2, Map.empty).suffix mustBe "_v2"
      }

      Scenario("a projection 0.12 built is build 0, with no suffix and its class as subscriber") {
        val (r, name) = (registry(), newName())
        val adopted = r.adopt(name, 4, "com.example.NotesProjection", Map("Note" -> 2))
        (adopted.number, adopted.suffix, adopted.subscriber, adopted.position.bulkDone) mustBe ((0, "", "com.example.NotesProjection", true))
        r.startBuild(name, 5, Map.empty).number mustBe 1
      }

      Scenario("an abandoned build is no longer in progress, and an abandoned first build no longer serves") {
        val (r, name) = (registry(), newName())
        r.startBuild(name, 1, Map.empty)
        r.abandon(name, 1)
        r.projection(name).map(p => (p.active, p.building)) mustBe Some((None, None))
        val next = r.startBuild(name, 2, Map.empty)
        r.projection(name).map(p => (p.active.map(_.number), p.building.map(_.number))) mustBe Some((Some(next.number), Some(next.number)))
      }

      Scenario("a build keeps its position, with the type it reached (D61, D96)") {
        val (r, name) = (registry(), newName())
        r.startBuild(name, 1, Map.empty)
        r.savePosition(name, 1, BuildPosition(bulkDone = false, 42L, typeIndex = 2))
        r.projection(name).flatMap(_.building.map(_.position)) mustBe Some(BuildPosition(bulkDone = false, 42L, typeIndex = 2))
        new RegistryBuildPositions(r, name, 1).read() mustBe BuildPosition(bulkDone = false, 42L, typeIndex = 2)
      }
    }
  }

  Feature("Dropping a build (F94)") {

    Scenario("F203 a name past PostgreSQL's 63 characters is refused before it is recorded") {
      val name = newName()
      val handle = new ProjectionBuild(postgres.startBuild(name, 1, Map.empty), postgres)
      an[IllegalArgumentException] must be thrownBy handle.table("t" * 63)
      an[IllegalArgumentException] must be thrownBy handle.documentStore("d" * 50)
      handle.table("t" * 40).length must be <= 63
    }

    Scenario("drops every table and sequence it named, and forgets it") {
      val name = newName()
      val build = postgres.startBuild(name, 1, Map.empty)
      val handle = new ProjectionBuild(build, postgres)
      val store = handle.documentStore("registry_spec")
      val own = handle.table("registry_spec_own")
      val sequence = handle.sequence("registry_spec_seq")
      DB.autoCommit { implicit s =>
        SQL(s"CREATE TABLE projection_$store (id BIGINT)").execute.apply()
        SQL(s"CREATE TABLE $own (id BIGINT)").execute.apply()
        SQL(s"CREATE SEQUENCE $sequence").execute.apply()
      }
      def exists(objectName: String) = DB.readOnly(implicit s => sql"SELECT to_regclass($objectName) IS NOT NULL".map(_.boolean(1)).single().get)

      an[IllegalStateException] must be thrownBy postgres.drop(name, build.number) // it is being built
      Seq("projection_" + store, own, sequence).map(exists) mustBe Seq(true, true, true)
      postgres.abandon(name, build.number)
      postgres.drop(name, build.number)

      Seq("projection_" + store, own, sequence).map(exists) mustBe Seq(false, false, false)
      postgres.projection(name).flatMap(_.building) mustBe None
    }

    Scenario("O4 a plan reads a database without the registry, and a registry without the later columns") {
      val name = newName()
      postgres.startBuild(name, 1, Map("Note" -> 1))
      postgres.switch(name, 1)
      val tables = Seq("projections", "projection_builds", "projection_history")
      def plan = UpdatePlan.read(Seq(ProjectionCode(name, 1, "com.example.Unknown")), Map("Note" -> 2)).map(_.reason)
      def run(statement: String) = DB.autoCommit(implicit s => SQL(statement).execute.apply())
      tables.foreach(t => run(s"ALTER TABLE $t RENAME TO ${t}_away"))
      try plan mustBe Seq(BuildReason.First) finally tables.foreach(t => run(s"ALTER TABLE ${t}_away RENAME TO $t"))

      val later = Seq("types", "worked_ms", "skipped")
      later.foreach(c => run(s"ALTER TABLE projection_builds RENAME COLUMN $c TO ${c}_away"))
      try plan mustBe Seq(BuildReason.ChangedContexts(Seq("Note"), certain = false))
      finally later.foreach(c => run(s"ALTER TABLE projection_builds RENAME COLUMN ${c}_away TO $c"))
    }

    Scenario("F372 a plan reads a database of 0.12, which has the read models' subscriptions and no registry") {
      val names = new io.reactivecqrs.core.types.PostgresTypesNamesState().initSchema()
      new io.reactivecqrs.core.projection.PostgresSubscriptionsState(names).initSchema()
      val subscriber = "com.example.OldNotes" + System.nanoTime()
      val id = names.typeIdByClassName(subscriber)
      DB.autoCommit { implicit s =>
        sql"""INSERT INTO subscriptions (id, subscriber_type_id, subscription_type, aggregate_id, aggregate_version)
             | VALUES (nextval('subscriptions_seq'), $id, 1, 1, 1)""".stripMargin.update()
        sql"CREATE TABLE IF NOT EXISTS components_versions (component_name VARCHAR(255) NOT NULL, component_type SMALLINT NOT NULL, component_version INT NOT NULL)".execute()
        sql"INSERT INTO components_versions VALUES ($subscriber, 2, 7)".update()
      }
      val tables = Seq("projections", "projection_builds", "projection_history", "projection_build_objects")
      tables.foreach(t => DB.autoCommit(implicit s => SQL(s"ALTER TABLE $t RENAME TO ${t}_away").execute.apply()))
      try UpdatePlan.read(Seq(ProjectionCode(subscriber, 8, subscriber)), Map("Note" -> 1)).map(p => (p.reason, p.bytes)) mustBe Seq((BuildReason.OtherVersion(7), 0L))
      finally tables.foreach(t => DB.autoCommit(implicit s => SQL(s"ALTER TABLE ${t}_away RENAME TO $t").execute.apply()))
    }

    Scenario("F374 a build's drop that waits for a lock holds up no other change of the projection's record") {
      val (name, table) = (newName(), "registry_kept_v1")
      postgres.startBuild(name, 1, Map.empty)
      postgres.recordObject(name, 1, table, sequence = false)
      postgres.switch(name, 1)
      postgres.startBuild(name, 2, Map.empty)
      postgres.switch(name, 2)
      DB.autoCommit(implicit s => SQL("CREATE TABLE " + table + " (id int)").execute.apply())
      val reader = ConnectionPool.borrow()
      reader.setAutoCommit(false)
      try {
        reader.createStatement().executeQuery("SELECT count(*) FROM " + table)
        val dropped = scala.concurrent.Future(scala.util.Try(postgres.drop(name, 1)))(scala.concurrent.ExecutionContext.global)
        Thread.sleep(500) // it waits for the reader, for 2 s
        val start = System.nanoTime()
        postgres.setPendingTarget(name, Some("aggregate:1"))
        (System.nanoTime() - start) / 1000000 must be < 1000L
        scala.concurrent.Await.result(dropped, scala.concurrent.duration.Duration(10, "seconds")).isFailure mustBe true
      } finally {
        reader.rollback()
        reader.close()
      }
      postgres.drop(name, 1)
      an[IllegalStateException] must be thrownBy postgres.drop(name, 2) // it serves
    }

    Scenario("reads what 0.12 recorded of projections and aggregates") {
      DB.autoCommit { implicit s =>
        sql"CREATE TABLE IF NOT EXISTS components_versions (component_name VARCHAR(255) NOT NULL, component_type SMALLINT NOT NULL, component_version INT NOT NULL)".execute()
        sql"INSERT INTO components_versions VALUES ('RegistrySpecProjection', 2, 7), ('io.example.Note', 1, 3)".update()
      }
      val legacy = postgres.legacyVersions()
      legacy.projections.get("RegistrySpecProjection") mustBe Some(7)
      legacy.aggregates.get("io.example.Note") mustBe Some(3)
    }
  }
}
