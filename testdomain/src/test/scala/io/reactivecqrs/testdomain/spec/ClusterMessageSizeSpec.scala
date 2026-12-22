package io.reactivecqrs.testdomain.spec

import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.cluster.Readiness
import io.reactivecqrs.core.documentstore.{Document, DocumentStore, NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.eventbus.{DeliveryOptions, EventsBusActor}
import io.reactivecqrs.core.eventbus.EventsBusActor._
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.{PostgresProjectionRegistry, ProjectionBuild, Projections, ProjectionsSettings}
import io.reactivecqrs.testdomain.shoppingcart._
import io.reactivecqrs.testkit.TestIds
import org.apache.pekko.actor.{Actor, ActorRef, ActorSystem, ExtendedActorSystem, Props}
import org.apache.pekko.cluster.sharding.ShardRegion.{CurrentShardRegionState, GetShardRegionState}
import org.apache.pekko.pattern.ask
import org.apache.pekko.serialization.Serialization
import org.apache.pekko.util.Timeout
import org.scalatest.concurrent.Eventually
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers
import org.scalatest.time.{Millis, Seconds, Span}
import org.scalatest.{BeforeAndAfterAll, GivenWhenThen}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Counts the states it receives, and answers none. */
class SilentStateSubscriber(received: java.util.concurrent.atomic.AtomicInteger) extends Actor {
  override def receive: Receive = { case _: AggregateWithType[_] => received.incrementAndGet() }
}

case class CartSizes(items: Int, versions: Vector[Int])
case class GetCartSizes(id: AggregateId)

/** How many items each cart's state had when it came, alone and with its events, and the versions of those events. */
class CartSizesProjection(val subscriptionsState: SubscriptionsState, states: DocumentStore[CartSizes], withEvents: DocumentStore[CartSizes]) extends ProjectionActor {
  protected val listeners = List(
    AggregateListener[ShoppingCart] { (id, _, _, cart) => implicit session =>
      states.updateDocument(0, id.asLong, _ => Document(CartSizes(cart.map(_.items.size).getOrElse(0), Vector())))
    },
    AggregateWithEventsListener[ShoppingCart] { (id, _, cart, events) => implicit session =>
      withEvents.updateDocument(0, id.asLong, existing => Document(CartSizes(cart.map(_.items.size).getOrElse(0),
        existing.map(_.document.versions).getOrElse(Vector()) ++ events.map(_.version.asInt))))
    })
  override protected def receiveQuery: Receive = {
    case GetCartSizes(id) => sender() ! ((states.getDocument(id.asLong).map(_.document), withEvents.getDocument(id.asLong).map(_.document)))
  }
  override protected val projectionName: String = "CartSizes"
}

/** Records the versions of each delivery it receives, and acknowledges it. */
class DeliveryRecorder(received: ConcurrentLinkedQueue[Seq[Int]]) extends Actor {
  override def receive: Receive = {
    case IdentifiableEvents(_, aggregateId, events, _) =>
      received.add(events.map(_.version.asInt))
      sender() ! MessageAck(self, aggregateId, events.map(_.version), EventsDelivery)
  }
}

/** A command that is no case class, so no other node could read it. */
class AddUnsendable(val userId: UserId, val aggregateId: AggregateId, val expectedVersion: AggregateVersion) extends Command[ShoppingCart, CustomCommandResponse[_]]

// F121: what crosses nodes fits Artery's frame (256 KiB by default), or fails at once.
class ClusterMessageSizeSpec extends AnyFeatureSpec with Matchers with Eventually with GivenWhenThen with BeforeAndAfterAll {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(30, Seconds), Span(200, Millis))
  implicit private val timeout: Timeout = Timeout(30.seconds)

  private val projectionOn = new ConcurrentHashMap[ActorSystem, ActorRef]()
  private val sizesOn = new ConcurrentHashMap[ActorSystem, ActorRef]()

  // The projection runs once, on the oldest node; the carts of these scenarios have their owners on the other one.
  private val nodes = CartCluster.start(2, subscribers = node => {
    val subscriptions = new PostgresSubscriptionsState(node.typesNames).initSchema()
    val projections = new Projections(node.system, ProjectionsSettings(node.eventStore, subscriptions, new PostgresProjectionRegistry().initSchema(),
      Seq(new ShardedCartContext)))
    val carts = projections.start[ClusterCartsProjection]("sized-carts", 1, "sizedCarts") { build =>
      new ClusterCartsProjection(subscriptions, new PostgresDocumentStore[ClusterCartItems](build.documentStore("sized_carts"), node.mpjsons, new NoopDocumentStoreCache))
    }
    projectionOn.put(node.system, carts)
    def store(build: ProjectionBuild, name: String) =
      new PostgresDocumentStore[CartSizes](build.documentStore(name), node.mpjsons, new NoopDocumentStoreCache)
    val sizes = projections.start[CartSizesProjection]("cart-sizes", 1, "cartSizes") { build =>
      new CartSizesProjection(subscriptions, store(build, "cart_sizes"), store(build, "cart_sizes_events"))
    }
    sizesOn.put(node.system, sizes)
    Seq(carts, sizes)
  })
  private val Vector(oldest, other) = nodes: @unchecked

  override def afterAll(): Unit = CartCluster.stop(nodes)

  private def askFor[T](ref: ActorRef, message: Any): T = Await.result(ref ? message, 30.seconds).asInstanceOf[T]

  /** `count` item names of `length` characters: 1 000 of 150 make an event serialized at about 450 bytes. */
  private def names(count: Int, length: Int, prefix: String): Vector[String] =
    (1 to count).toVector.map(i => (prefix + " " + i + " ").padTo(length, 'x'))

  // A new cart whose owner runs on `node`: carts are made through it until one's shard is there.
  private def cartOwnedBy(node: TestNode): AggregateId =
    Iterator.continually(askFor[CustomCommandResponse[_]](node.carts, CreateShoppingCart(None, UserId(1), "sized"))).take(40)
      .collect { case SuccessResponse(id, _) => id }
      .find(id => askFor[CurrentShardRegionState](node.cartOwners, GetShardRegionState).shards.exists(_.entityIds.contains(id.asLong.toString)))
      .getOrElse(throw new IllegalStateException("No cart's owner landed on " + node.cluster.selfAddress))

  private def addItems(node: TestNode, cart: AggregateId, version: Int, items: Vector[String]): CustomCommandResponse[_] =
    askFor[CustomCommandResponse[_]](node.carts, AddItems(UserId(1), cart, AggregateVersion(version), items))

  Feature("Messages between nodes fit the frame (F121)") {

    Scenario("a subscriber on another node takes many large events in messages that fit the frame") {
      Given("a subscriber on the oldest node, of the carts published on the other node's bus")
      // F188: a bus that has not started keeps no publication, only its aggregate, for its owner to publish again from
      // its outbox; the events published here have no outbox, so they go once the bus runs.
      eventually(Readiness(other.system).ready mustBe true)
      val received = new ConcurrentLinkedQueue[Seq[Int]]()
      val recorder = oldest.system.actorOf(Props(new DeliveryRecorder(received)))
      val remote = other.system.asInstanceOf[ExtendedActorSystem].provider.resolveActorRef(Serialization.serializedActorPath(recorder))
      other.eventBus ! AddSubscriptions(Seq(SubscribeForEvents(AggregateType.of[ShoppingCart], remote)))

      When("1 000 events of about 450 bytes each are published there at once, more than one message between nodes carries")
      val id = AggregateId(TestIds.aggregate())
      val events = names(1000, 150, "item").zipWithIndex.map { case (name, i) =>
        EventInfo[ShoppingCart](AggregateVersion(i + 1), ItemAdded(name), UserId(1), Instant.now)
      }
      other.eventBus ! PublishEvents(AggregateType.of[ShoppingCart], events, id, None)

      Then("every event arrives, in several messages")
      eventually(received.asScala.flatten.toSet mustBe (1 to 1000).toSet)
      received.size must be > 1
      other.eventBus ! RemoveSubscriber(remote)
    }

    Scenario("F222 the window of a subscriber on another node counts the states its messages carry") {
      val received = new java.util.concurrent.atomic.AtomicInteger()
      val silent = oldest.system.actorOf(Props(new SilentStateSubscriber(received)))
      val remote = other.system.asInstanceOf[ExtendedActorSystem].provider.resolveActorRef(Serialization.serializedActorPath(silent))
      val bus = other.system.actorOf(Props(new EventsBusActor(DeliveryOptions(windowBytes = 400 * 1024))))
      bus ! RegisterSubscribers(Nil)
      bus ! AddSubscriptions(Seq(SubscribeForAggregates(AggregateType.of[ShoppingCart], remote)))

      val state = ShoppingCart("large", names(500, 200, "item").zipWithIndex.map { case (name, i) => Item(i, name) }) // about 100 KB
      (1 to 10).foreach { _ =>
        val event = EventInfo[ShoppingCart](AggregateVersion(1), ItemAdded("x"), UserId(1), Instant.now)
        bus ! PublishEvents(AggregateType.of[ShoppingCart], Seq(event), AggregateId(TestIds.aggregate()), Some(state))
      }

      Thread.sleep(2000)
      received.get must (be >= 1 and be <= 4) // 400 KB of states; without them counted, all ten
      other.system.stop(bus)
    }

    Scenario("a command with many events reaches a projection on another node") {
      Given("a cart whose owner runs on another node than the projection")
      val cart = cartOwnedBy(other)

      When("one command adds 1 000 items: its events are more than one message between nodes carries")
      val added = names(1000, 150, "added")
      addItems(other, cart, 1, added) mustBe a[SuccessResponse]

      Then("the projection has every item")
      eventually(askFor[Option[Vector[String]]](projectionOn.get(oldest.system), GetClusterCartItems(cart)) mustBe Some(added))
    }

    Scenario("F365 a state too large for the frame reaches the listeners of a projection on another node") {
      Given("a cart whose owner runs on another node than the projection, and whose state outgrows a message between nodes")
      val cart = cartOwnedBy(other)
      (0 until 3).foreach(i => addItems(other, cart, 1 + i * 1000, names(1000, 150, "part " + i)) mustBe a[SuccessResponse])

      Then("the projection has its last state, alone and with every event once")
      def sizes = askFor[(Option[CartSizes], Option[CartSizes])](sizesOn.get(oldest.system), GetCartSizes(cart))
      eventually(sizes mustBe ((Some(CartSizes(3000, Vector())), Some(CartSizes(3000, (1 to 3001).toVector)))))
      And("nothing of it stays in the outbox, and no failure is recorded")
      eventually(other.eventStore.oldestVersionToPublish(cart) mustBe None)
      askFor[ProjectionStatus](sizesOn.get(oldest.system), GetProjectionStatus).failures.filter(_.aggregateId == cart) mustBe empty // other suites' carts may fail

      When("it changes again")
      askFor[CustomCommandResponse[_]](other.carts, AddItemConcurrently(UserId(1), cart, "last")) mustBe a[SuccessResponse]
      Then("so does the projection")
      eventually(sizes mustBe ((Some(CartSizes(3001, Vector())), Some(CartSizes(3001, (1 to 3002).toVector)))))
    }

    Scenario("F365 an event too large for the frame reaches an events listener on another node") {
      val cart = cartOwnedBy(other)
      askFor[CustomCommandResponse[_]](other.carts, AddItemConcurrently(UserId(1), cart, "huge 300000")) mustBe a[SuccessResponse]
      askFor[CustomCommandResponse[_]](other.carts, AddItemConcurrently(UserId(1), cart, "small")) mustBe a[SuccessResponse]
      eventually(askFor[Option[Vector[String]]](projectionOn.get(oldest.system), GetClusterCartItems(cart)).map(_.map(_.length)) mustBe Some(Vector(300000, 5)))
      eventually(other.eventStore.oldestVersionToPublish(cart) mustBe None)
    }

    Scenario("every event of an aggregate whose owner runs on another node comes in one answer") {
      Given("a cart of 1 001 events, more than one message between nodes carries")
      val cart = cartOwnedBy(other)
      addItems(other, cart, 1, names(1000, 150, "event")) mustBe a[SuccessResponse]

      Then("both nodes answer with every event")
      Seq(oldest, other).foreach { node =>
        askFor[Try[Seq[EventInfo[ShoppingCart]]]](node.carts, GetEventsForAggregate(cart)).get.size mustBe 1001
      }
    }

    Scenario("an answer too large for the frame fails at once for an asker on another node") {
      Given("a cart whose state is larger than one message between nodes carries")
      val cart = cartOwnedBy(other)
      addItems(other, cart, 1, names(1000, 150, "first")) mustBe a[SuccessResponse]
      addItems(other, cart, 1001, names(1000, 150, "second")) mustBe a[SuccessResponse]

      Then("asked from the other node, it fails at once, naming the size")
      val started = System.nanoTime()
      val asked = oldest.carts ? GetAggregate(cart)
      Try(Await.result(asked, 30.seconds)).failed.get mustBe a[MessageTooLargeException]
      (System.nanoTime() - started).nanos must be < 10.seconds

      And("asked on the owner's node, it is answered")
      askFor[Try[Aggregate[ShoppingCart]]](other.carts, GetAggregate(cart)).get.aggregateRoot.get.items.size mustBe 2000
    }

    Scenario("a command too large to cross nodes is refused at once, wherever its owner runs") {
      Given("a cart whose owner runs on one of the nodes")
      val cart = cartOwnedBy(other)

      Then("a command larger than one message between nodes carries is refused through either node")
      Seq(oldest, other).foreach { node =>
        addItems(node, cart, 1, names(2000, 150, "big")) match {
          case FailureResponse(reasons) => reasons.head must include("too large")
          case response => fail("Not refused through " + node.cluster.selfAddress + ": " + response)
        }
      }
      askFor[Try[Aggregate[ShoppingCart]]](other.carts, GetAggregate(cart)).get.version mustBe AggregateVersion(1)
    }

    Scenario("F329 a command of a class that cannot be sent is refused, however small it is and however often it comes") {
      val cart = cartOwnedBy(other)
      (1 to 2).foreach { _ =>
        askFor[CustomCommandResponse[_]](other.carts, new AddUnsendable(UserId(1), cart, AggregateVersion(1))) match {
          case FailureResponse(reasons) => reasons.head must include("cannot be sent between nodes")
          case response => fail("Not refused: " + response)
        }
      }
    }
  }
}
