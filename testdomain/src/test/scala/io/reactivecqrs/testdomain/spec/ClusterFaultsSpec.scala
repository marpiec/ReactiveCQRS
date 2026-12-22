package io.reactivecqrs.testdomain.spec

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.cluster.Singletons
import io.reactivecqrs.core.delivery.{OutboxPollerActor, OutboxPollerOptions, RedeliveryPolicy}
import io.reactivecqrs.core.documentstore.{Document, DocumentStore, NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.eventbus.EventsBusActor
import io.reactivecqrs.core.eventbus.EventsBusActor.AddSubscriptions
import io.reactivecqrs.core.projection.{PostgresSubscriptionsState, ProjectionActor, SubscriptionsState}
import io.reactivecqrs.core.rebuild.ProjectionSupervisor.{Builds, GetBuilds, RebuildProjection, RebuildStarted}
import io.reactivecqrs.core.rebuild.{PostgresProjectionRegistry, Projections, ProjectionsSettings}
import io.reactivecqrs.testdomain.shoppingcart._
import io.reactivecqrs.testkit.TestCluster
import org.apache.pekko.actor.{ActorRef, ActorSystem, CoordinatedShutdown, Props}
import org.apache.pekko.cluster.{Cluster, MemberStatus}
import org.apache.pekko.pattern.ask
import org.apache.pekko.remote.TestPartition
import org.apache.pekko.util.Timeout
import org.scalatest.GivenWhenThen
import org.scalatest.concurrent.Eventually
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import scalikejdbc._

import scala.concurrent.Await
import scala.concurrent.duration._

/** What a node's bus does with the next `AddSubscriptions` it gets, as a network that loses, delays or repeats messages. */
sealed trait SubscriptionFault
object SubscriptionFault {
  case object RequestLost extends SubscriptionFault
  case object AnswerLost extends SubscriptionFault
  case object Repeated extends SubscriptionFault
  case class Delayed(by: FiniteDuration) extends SubscriptionFault
}

class SubscriptionFaults {
  private val armed = new AtomicReference(Option.empty[(SubscriptionFault, Int)])
  val met = new AtomicInteger()
  def arm(fault: SubscriptionFault, times: Int): Unit = { met.set(0); armed.set(Some(fault -> times)) }
  def clear(): Unit = armed.set(None)
  def next(): Option[SubscriptionFault] = {
    val before = armed.getAndUpdate(_.collect { case (fault, times) if times > 1 => fault -> (times - 1) })
    before.foreach(_ => met.incrementAndGet())
    before.map(_._1)
  }
}

class FaultyBus(faults: SubscriptionFaults) extends EventsBusActor {
  private case class Arrived(add: AddSubscriptions)
  override def aroundReceive(receive: Receive, message: Any): Unit = message match {
    case add: AddSubscriptions => faults.next() match {
      case None => super.aroundReceive(receive, add)
      case Some(SubscriptionFault.RequestLost) => ()
      case Some(SubscriptionFault.AnswerLost) => self.tell(Arrived(add), context.system.deadLetters)
      case Some(SubscriptionFault.Repeated) => (1 to 2).foreach(_ => self.tell(Arrived(add), sender()))
      case Some(SubscriptionFault.Delayed(by)) => context.system.scheduler.scheduleOnce(by, self, Arrived(add))(context.dispatcher, sender())
    }
    case Arrived(add) => super.aroundReceive(receive, add)
    case other => super.aroundReceive(receive, other)
  }
}

/** Every cart's items, each event adding its own: a missed event is a missing item, a repeated one is there twice. A build
  * of it waits at its first cart while `held`. */
class FaultCartsProjection(val subscriptionsState: SubscriptionsState, store: DocumentStore[ClusterCartItems], held: () => Boolean) extends ProjectionActor {
  protected val listeners = List(EventsListener[ShoppingCart] { (id, events) => implicit session =>
    while (rebuilding && held()) Thread.sleep(20)
    val added = events.map(_.event).collect { case ItemAdded(name) => name }
    store.updateDocument(0, id.asLong, existing => Document(ClusterCartItems(existing.map(_.document.items).getOrElse(Vector()) ++ added)))
  })
  override protected def receiveQuery: Receive = {
    case GetClusterCartItems(id) => sender() ! store.getDocument(id.asLong).map(_.document.items)
  }
  override protected val projectionName: String = "FaultCarts"
}

// C10: whatever a cluster does to a build's messages, its bus subscriptions and its supervisor, the last event before
// silence reaches the read model, once, and the outbox empties (C3).
class ClusterFaultsSpec extends AnyFeatureSpec with Matchers with Eventually with GivenWhenThen {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(90, Seconds), Span(200, Millis))
  implicit private val timeout: Timeout = Timeout(30.seconds)

  // Two seconds until a restart or a repeated question; a delivery lost with a node comes again after 2 or 4.
  private val poller = OutboxPollerOptions(firstPollAfter = 1.second, pollInterval = 1.second,
    redelivery = RedeliveryPolicy.Options(attemptsAfter = Seq(2.seconds, 4.seconds), giveUpAfter = 2.minutes))

  /** A cluster whose nodes answer their own commands and run the projection `name` once, with a bus of each that can fail. */
  private class Carts(name: String, size: Int, extra: String = "") {
    @volatile var held = false
    private val leaving = ConcurrentHashMap.newKeySet[ActorSystem]() // nodes whose listeners are held no more
    private val projectionOn = new ConcurrentHashMap[ActorSystem, ActorRef]()
    private val faultsOf = new ConcurrentHashMap[ActorSystem, SubscriptionFaults]()
    private val local: Int => ShoppingCartAggregateContext = _ => new ShoppingCartAggregateContext
    private val table = "faults_" + name.replace('-', '_')

    private def onNode(node: TestNode): Seq[ActorRef] = {
      val subscriptions = new PostgresSubscriptionsState(node.typesNames).initSchema()
      val projections = new Projections(node.system, ProjectionsSettings(node.eventStore, subscriptions, new PostgresProjectionRegistry().initSchema(),
        Seq(new ShoppingCartAggregateContext), restartAfter = 2.seconds))
      val carts = projections.start[FaultCartsProjection]("faults-" + name, 1, "faultsCarts") { build =>
        new FaultCartsProjection(subscriptions, new PostgresDocumentStore[ClusterCartItems](build.documentStore(table), node.mpjsons, new NoopDocumentStoreCache),
          () => held && !leaving.contains(node.system))
      }
      projectionOn.put(node.system, carts)
      Singletons.start(node.system, "outboxPoller", Props(new OutboxPollerActor(node.eventStore, node.eventBus, poller)))
      Seq(carts)
    }
    private def bus(system: ActorSystem): Props = {
      val faults = new SubscriptionFaults
      faultsOf.put(system, faults)
      Props(new FaultyBus(faults))
    }

    var nodes: Vector[TestNode] = CartCluster.start(size, extra, onNode, carts = local, bus = bus)
    private var added = Map[AggregateId, Vector[String]]()

    def join(): TestNode = {
      val node = CartCluster.join(nodes.head, 1, extra, onNode, carts = local, bus = bus).head
      nodes :+= node
      node
    }
    /** `node` leaves as a deployment stops it; a listener at work there finishes once it is leaving. */
    def leave(node: TestNode, seenBy: TestNode): Unit = {
      val left = CoordinatedShutdown(node.system).run(CoordinatedShutdown.UnknownReason)
      eventually(seenBy.cluster.state.members.filter(_.status == MemberStatus.Up).map(_.address) must not contain node.cluster.selfAddress)
      leaving.add(node.system)
      Await.result(left, 60.seconds)
      Await.result(node.system.whenTerminated, 60.seconds)
      nodes = nodes.filterNot(_ eq node)
    }
    def crash(node: TestNode): Unit = {
      TestCluster.crash(node.system)
      nodes = nodes.filterNot(_ eq node)
    }
    def faults(node: TestNode): SubscriptionFaults = faultsOf.get(node.system)
    def answerOf[T](node: TestNode, message: Any): T = Await.result(projectionOn.get(node.system) ? message, 30.seconds).asInstanceOf[T]
    def builds(node: TestNode): Builds = answerOf[Builds](node, GetBuilds)

    /** A cart with one item, made on `node`. */
    def cart(node: TestNode, item: String): AggregateId = {
      val SuccessResponse(id, version) = Await.result(node.carts ? CreateShoppingCart(None, UserId(1), item), 30.seconds): @unchecked
      Await.result(node.carts ? AddItem(UserId(1), id, version, item), 30.seconds) mustBe a[SuccessResponse]
      added += id -> Vector(item)
      id
    }

    def rebuild(node: TestNode): Int = eventually(answerOf[Any](node, RebuildProjection) match {
      case RebuildStarted(build) => build
      case other => fail("Not rebuilt: " + other)
    })
    def switched(node: TestNode, build: Int): Unit = eventually {
      val now = builds(node)
      now.active.map(_.number) mustBe Some(build)
      now.building mustBe None
    }

    /** Every cart made so far is in the read model as its events say, and nothing waits in the outbox. */
    def complete(node: TestNode): Unit = eventually {
      added.map { case (id, _) => id -> answerOf[Option[Vector[String]]](node, GetClusterCartItems(id)) } mustBe added.map { case (id, items) => id -> Some(items) }
      DB.readOnly { implicit session =>
        sql"SELECT count(*) FROM events_to_publish WHERE aggregate_id IN (${added.keys.map(_.asLong).toSeq})".map(_.int(1)).single().get mustBe 0
      }
    }
    def stop(): Unit = CartCluster.stop(nodes)
  }

  private def inCluster(name: String, size: Int, extra: String = "")(test: Carts => Unit): Unit = {
    val carts = new Carts(name, size, extra)
    try {
      carts.nodes.foreach(node => eventually(carts.builds(node).active.isDefined mustBe true))
      test(carts)
    } finally {
      carts.held = false
      carts.stop()
    }
  }

  Feature("C10 A rebuild while the cluster fails") {

    Scenario("the subscriptions of a new build are lost, answered in vain, repeated or late on another node's bus") {
      inCluster("messages", 2) { carts =>
        val Vector(nodeA, nodeB) = carts.nodes: @unchecked
        carts.cart(nodeB, "before")
        for ((fault, times) <- Seq(SubscriptionFault.RequestLost -> 2, SubscriptionFault.AnswerLost -> 2, SubscriptionFault.Repeated -> 1,
          SubscriptionFault.Delayed(5.seconds) -> 1)) withClue(s"$fault: ") {
          carts.faults(nodeB).arm(fault, times)
          val build = carts.rebuild(nodeA)
          eventually(carts.faults(nodeB).met.get must be >= 1)
          carts.cart(nodeB, "the last one, " + fault)
          carts.switched(nodeA, build)
          carts.complete(nodeB)
        }
      }
    }

    Scenario("a node joins while a build waits for another's bus, and stores the last event") {
      inCluster("joining", 2) { carts =>
        val Vector(nodeA, nodeB) = carts.nodes: @unchecked
        carts.cart(nodeA, "before")
        carts.faults(nodeB).arm(SubscriptionFault.RequestLost, 1000)
        val build = carts.rebuild(nodeA)
        eventually(carts.faults(nodeB).met.get must be >= 1)
        val nodeC = carts.join()
        carts.cart(nodeC, "from the new node")
        carts.builds(nodeA).active.map(_.number) must not be Some(build)
        carts.faults(nodeB).clear()
        carts.switched(nodeC, build)
        carts.complete(nodeC)
      }
    }

    Scenario("the supervisor moves before the switch, as its node leaves, and right after it, as its node crashes") {
      // Four nodes: three are left for the crash, and the two that see it are the majority, which stays.
      inCluster("moving", 4, TestCluster.crashable) { carts =>
        val Vector(nodeA, nodeB, nodeC, _) = carts.nodes: @unchecked
        carts.cart(nodeC, "before")
        When("the oldest node leaves with a build at work")
        carts.held = true
        val build = carts.rebuild(nodeA)
        carts.cart(nodeA, "stored on the node that leaves")
        carts.leave(nodeA, seenBy = nodeC)
        carts.cart(nodeC, "stored while the supervisor moves")
        carts.held = false
        Then("the build goes on where the supervisor runs now, and misses nothing")
        carts.switched(nodeC, build)
        carts.complete(nodeC)

        When("that node crashes right after a switch")
        val next = carts.rebuild(nodeC)
        carts.switched(nodeC, next)
        carts.cart(nodeC, "stored right after the switch")
        carts.crash(nodeB)
        carts.cart(nodeC, "stored while the crash is not noticed")
        Then("the nodes left serve the new build, whole")
        carts.switched(nodeC, next)
        carts.complete(nodeC)
      }
    }

    Scenario("a network that is lost between two nodes during a rebuild, and comes back") {
      inCluster("partition", 2, TestPartition.possible + "\npekko.cluster.split-brain-resolver.stable-after = 40s\npekko.cluster.split-brain-resolver.down-all-when-unstable = off\n") { carts =>
        val Vector(nodeA, nodeB) = carts.nodes: @unchecked
        carts.cart(nodeB, "before")
        carts.held = true
        val build = carts.rebuild(nodeA)
        TestPartition.cut(nodeA.system, nodeB.system)
        carts.held = false
        eventually(Cluster(nodeA.system).state.unreachable.map(_.address) mustBe Set(nodeB.cluster.selfAddress))
        carts.cart(nodeB, "stored on the other side")
        carts.cart(nodeA, "stored on this side")
        TestPartition.heal(nodeA.system, nodeB.system)
        eventually(Cluster(nodeA.system).state.unreachable mustBe empty)
        carts.switched(nodeB, build)
        carts.complete(nodeB)
      }
    }
  }
}
