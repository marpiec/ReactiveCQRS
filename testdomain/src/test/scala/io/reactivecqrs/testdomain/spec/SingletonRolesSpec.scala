package io.reactivecqrs.testdomain.spec

import java.util.concurrent.ConcurrentHashMap

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.cluster.Singletons
import io.reactivecqrs.core.delivery.{OutboxPollerActor, OutboxPollerOptions, RedeliveryPolicy}
import io.reactivecqrs.core.documentstore.{NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.projection.PostgresSubscriptionsState
import io.reactivecqrs.core.rebuild.{PostgresProjectionRegistry, Projections, ProjectionsSettings}
import io.reactivecqrs.testdomain.shoppingcart._
import io.reactivecqrs.testkit.TestCluster
import org.apache.pekko.actor.{ActorIdentity, ActorRef, ActorSystem, CoordinatedShutdown, Identify, Props}
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout
import org.scalatest.{BeforeAndAfterAll, GivenWhenThen}
import org.scalatest.concurrent.Eventually
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import scala.concurrent.Await
import scala.concurrent.duration._

// A2: what runs once keeps to the nodes of a role, and the nodes that take the commands run none of it.
class SingletonRolesSpec extends AnyFeatureSpec with Matchers with Eventually with GivenWhenThen with BeforeAndAfterAll {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(90, Seconds), Span(200, Millis))
  implicit private val timeout: Timeout = Timeout(30.seconds)

  private val poller = OutboxPollerOptions(firstPollAfter = 1.second, pollInterval = 1.second,
    redelivery = RedeliveryPolicy.Options(attemptsAfter = Seq(2.seconds, 4.seconds), giveUpAfter = 2.minutes))
  private val projectionOn = new ConcurrentHashMap[ActorSystem, ActorRef]()

  private def onNode(node: TestNode): Seq[ActorRef] = {
    val subscriptions = new PostgresSubscriptionsState(node.typesNames).initSchema()
    val projections = new Projections(node.system, ProjectionsSettings(node.eventStore, subscriptions, new PostgresProjectionRegistry().initSchema(),
      Seq(new ShoppingCartAggregateContext), restartAfter = 2.seconds))
    val carts = projections.start[ClusterCartsProjection]("roles-carts", 1, "rolesCarts") { build =>
      new ClusterCartsProjection(subscriptions, new PostgresDocumentStore[ClusterCartItems](build.documentStore("roles_carts"), node.mpjsons, new NoopDocumentStoreCache))
    }
    projectionOn.put(node.system, carts)
    Singletons.start(node.system, "outboxPoller", Props(new OutboxPollerActor(node.eventStore, node.eventBus, poller)))
    Seq(carts)
  }

  private val everyNode = TestCluster.crashable + "\npekko.cluster.singleton.role = projections\n"
  private val projecting = everyNode + "pekko.cluster.roles = [projections]\n"
  private val local: Int => ShoppingCartAggregateContext = _ => new ShoppingCartAggregateContext

  private val first = CartCluster.start(1, projecting, onNode, carts = local).head
  private val Vector(commandsA, commandsB) = CartCluster.join(first, 2, everyNode, onNode, carts = local): @unchecked
  private val second = CartCluster.join(first, 1, projecting, onNode, carts = local).head
  private var all = Vector(first, commandsA, commandsB, second)

  override def afterAll(): Unit = CartCluster.stop(all)

  /** Whether the projection's supervisor runs on this node. */
  private def runsOn(node: TestNode): Boolean =
    Await.result((node.system.actorSelection("/user/rolesCarts/singleton") ? Identify(1)).mapTo[ActorIdentity], 30.seconds).ref.isDefined

  private def cart(node: TestNode, item: String): AggregateId = {
    val SuccessResponse(id, version) = Await.result(node.carts ? CreateShoppingCart(None, UserId(1), item), 30.seconds): @unchecked
    Await.result(node.carts ? AddItem(UserId(1), id, version, item), 30.seconds) mustBe a[SuccessResponse]
    id
  }
  private def projected(asked: TestNode, id: AggregateId, item: String): Unit = eventually {
    Await.result(projectionOn.get(asked.system) ? GetClusterCartItems(id), 30.seconds) mustBe Some(Vector(item))
  }

  Feature("Singletons on the nodes of a role") {

    Scenario("they run on the role's oldest node, take every node's events, and move only among the role's nodes") {
      Given("a node of the role, two nodes without it, and a second node of the role, the youngest")
      eventually(all.map(runsOn) mustBe Vector(true, false, false, false))
      projected(commandsB, cart(commandsA, "apple"), "apple")
      projected(commandsA, cart(first, "pear"), "pear")

      When("the first node leaves, as in a rolling restart")
      Await.result(CoordinatedShutdown(first.system).run(CoordinatedShutdown.UnknownReason), 60.seconds)
      Await.result(first.system.terminate(), 60.seconds)
      all = all.filterNot(_ eq first)
      val duringTheMove = cart(commandsA, "plum")
      Then("the role's other node takes over, though the nodes of the commands are older")
      eventually(all.map(runsOn) mustBe Vector(false, false, true))
      projected(commandsB, duringTheMove, "plum")

      When("another node of the role joins, and the one at work crashes")
      val third = CartCluster.join(commandsA, 1, projecting, onNode, carts = local).head
      TestCluster.crash(second.system)
      all = Vector(commandsA, commandsB, third)
      val duringTheCrash = cart(commandsB, "fig")
      Then("the new one takes over")
      eventually(all.map(runsOn) mustBe Vector(false, false, true))
      projected(commandsA, duringTheCrash, "fig")
      projected(third, cart(commandsB, "kiwi"), "kiwi")
    }
  }
}
