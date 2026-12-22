package io.reactivecqrs.testdomain.spec

import java.util.concurrent.ConcurrentHashMap

import io.reactivecqrs.core.documentstore.{NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.operations.Operations.GetProblems
import io.reactivecqrs.core.operations._
import io.reactivecqrs.core.projection.PostgresSubscriptionsState
import io.reactivecqrs.core.rebuild.{PostgresProjectionRegistry, Projections, ProjectionsSettings}
import org.apache.pekko.actor.{ActorRef, ActorSystem}
import io.reactivecqrs.testkit.TestCluster
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout
import org.scalatest.{BeforeAndAfterAll, GivenWhenThen}
import org.scalatest.concurrent.Eventually
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import scala.concurrent.Await
import scala.concurrent.duration._

// O2, O5: any node answers what is wrong for the whole cluster.
class ClusterOperationsSpec extends AnyFeatureSpec with Matchers with Eventually with GivenWhenThen with BeforeAndAfterAll {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(60, Seconds), Span(200, Millis))
  implicit private val timeout: Timeout = Timeout(30.seconds)

  private val operationsOn = new ConcurrentHashMap[ActorSystem, ActorRef]()

  private def onNode(node: TestNode): Seq[ActorRef] = {
    val subscriptions = new PostgresSubscriptionsState(node.typesNames).initSchema()
    val projections = new Projections(node.system, ProjectionsSettings(node.eventStore, subscriptions, new PostgresProjectionRegistry().initSchema(), Seq(new ShardedCartContext)))
    val carts = projections.start[ClusterCartsProjection]("operations-carts", 1, "operationsCarts") { build =>
      new ClusterCartsProjection(subscriptions, new PostgresDocumentStore[ClusterCartItems](build.documentStore("operations_carts"), node.mpjsons, new NoopDocumentStoreCache))
    }
    operationsOn.put(node.system, Operations.start(node.system, OperationsSources(node.eventBus, () => Seq(carts), eventStore = Some(node.eventStore), answerWithin = 3.seconds)))
    Seq(carts)
  }

  private val nodes = CartCluster.start(3, TestCluster.crashable, onNode, i => if (i == 1) "1.0.1" else "1.0.0")
  private val Vector(nodeA, nodeB, nodeC) = nodes: @unchecked
  private var joined = Vector[TestNode]()

  override def afterAll(): Unit = CartCluster.stop(nodes ++ joined)

  private def problemsOn(node: TestNode): Problems = Await.result((operationsOn.get(node.system) ? GetProblems).mapTo[Problems], 30.seconds)
  private def address(node: TestNode): String = node.cluster.selfAddress.host.get + ":" + node.cluster.selfAddress.port.get

  Feature("One answer for the cluster") {

    Scenario("O5 every node names all, their versions, and that these differ; and what only another knows") {
      eventually {
        for (node <- nodes) {
          val answer = problemsOn(node)
          answer.answeredBy mustBe address(node)
          answer.nodes.toSet mustBe Set(NodeView(address(nodeA), "1.0.0", answered = true), NodeView(address(nodeB), "1.0.1", answered = true),
            NodeView(address(nodeC), "1.0.0", answered = true))
          answer.problems.map(_.code) mustBe Seq(ProblemCode.VersionsDiffer)
        }
      }

      When("the event bus of the second node answers no more")
      nodeB.system.stop(nodeB.eventBus)
      Then("the first one says so, naming the node")
      eventually {
        val silent = problemsOn(nodeA).problems.filter(_.code == ProblemCode.NoAnswer)
        silent.map(p => (p.subject, p.node)) mustBe Seq(("the event bus of " + address(nodeB), Some(address(nodeB))))
      }
    }

    Scenario("A5, O5 a node that is lost is listed, until another joins in its place") {
      When("the third node crashes")
      TestCluster.crash(nodeC.system)
      Then("the first one lists it as lost once the cluster removed it")
      eventually {
        val answer = problemsOn(nodeA)
        answer.nodes.map(_.name).toSet mustBe Set(address(nodeA), address(nodeB))
        answer.problems.filter(_.code == ProblemCode.NodeLost).map(p => (p.subject, p.since.isDefined)) mustBe Seq((address(nodeC), true))
      }

      When("another node joins")
      joined = CartCluster.join(nodeA, 1, subscribers = onNode, appVersion = _ => "1.0.0")
      Then("no node is lost any more")
      eventually(problemsOn(nodeA).problems.map(_.code).toSet mustBe Set(ProblemCode.VersionsDiffer, ProblemCode.NoAnswer)) // the second node's bus
    }
  }
}
