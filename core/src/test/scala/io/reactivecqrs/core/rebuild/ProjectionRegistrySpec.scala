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

      postgres.drop(name, build.number)

      Seq("projection_" + store, own, sequence).map(exists) mustBe Seq(false, false, false)
      postgres.projection(name).flatMap(_.building) mustBe None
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
