package io.reactivecqrs.testdomain.spec

import org.apache.pekko.actor.{ActorRef, ActorSystem, Props}
import org.apache.pekko.serialization.SerializationExtension
import org.apache.pekko.util.Timeout
import io.mpjsons.MPJsons
import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.commandhandler.{AggregateCommandBusActor, PostgresCommandResponseState}
import io.reactivecqrs.core.delivery.OutboxPollerActor
import io.reactivecqrs.core.documentstore.{MemoryDocumentStore, NoopDocumentStoreCache, PostgresDocumentStore}
import io.reactivecqrs.core.eventbus._
import io.reactivecqrs.core.eventstore.PostgresEventStoreState
import io.reactivecqrs.core.projection.PostgresSubscriptionsState
import io.reactivecqrs.core.saga.{PostgresSagaState, SagaRunner}
import io.reactivecqrs.core.types.PostgresTypesNamesState
import io.reactivecqrs.core.uid.{PostgresUidGenerator, UidGeneratorActor}
import io.reactivecqrs.core.util.BlockingDispatcher
import io.reactivecqrs.testdomain.shoppingcart.MultipleCartCreatorSaga.{CartsCreated, CartsCreationFailure, CreateMultipleCarts, MultipleCartCreatorSagaResponse}
import io.reactivecqrs.testdomain.shoppingcart.{ShoppingCartAggregateContext, _}
import io.reactivecqrs.testkit.{CommonSpec, TestDatabase}

import scala.concurrent.duration._
import scala.util.Try


class ReactiveTestDomainSpec extends CommonSpec {


  TestDatabase.init()



  private class Fixture {

    val system = ActorSystem("main-actor-system")

    val mpjsons = new MPJsons
    val typesNamesState = new PostgresTypesNamesState().initSchema()
    val eventStoreState = new PostgresEventStoreState(mpjsons, typesNamesState).initSchema() // or MemoryEventStore

    val commandResponseState = new PostgresCommandResponseState(mpjsons, typesNamesState).initSchema()

    val userId = UserId(1L)
    val serialization = SerializationExtension(system)

    val aggregatesUidGenerator = new PostgresUidGenerator("aggregates_uids_seq") // or MemoryUidGenerator
    val commandsUidGenerator = new PostgresUidGenerator("commands_uids_seq") // or MemoryUidGenerator
    val sagasUidGenerator = new PostgresUidGenerator("sagas_uids_seq") // or MemoryUidGenerator
    val uidGenerator = system.actorOf(Props(new UidGeneratorActor(aggregatesUidGenerator, commandsUidGenerator, sagasUidGenerator)), "uidGenerator")

    val eventBusActor = system.actorOf(Props(new EventsBusActor()), "eventBus")

    val shoppingCartContext = new ShoppingCartAggregateContext
    val shoppingCartCommandBus: ActorRef = system.actorOf(
      AggregateCommandBusActor(shoppingCartContext, uidGenerator, eventStoreState, commandResponseState, eventBusActor), "ShoppingCartCommandBus")

    val sagaState = new PostgresSagaState(mpjsons, typesNamesState)
    sagaState.initSchema()

    val multipleCartCreatorSaga: ActorRef = system.actorOf(SagaRunner.props(
      new MultipleCartCreatorSaga(shoppingCartCommandBus)(system.dispatcher, Timeout(60.seconds)), uidGenerator, sagaState))
    val subscriptionsState = new PostgresSubscriptionsState(typesNamesState)
    subscriptionsState.initSchema()


    val inMemory = false

    private val storeA = if(inMemory) {
      new MemoryDocumentStore[String]
    } else {
      new PostgresDocumentStore[String]("storeA", mpjsons, new NoopDocumentStoreCache)
    }
    private val storeB = if(inMemory) {
      new MemoryDocumentStore[String]
    } else {
      new PostgresDocumentStore[String]("storeB", mpjsons, new NoopDocumentStoreCache)
    }


    val shoppingCartsListProjectionEventsBased = system.actorOf(Props(new ShoppingCartsListProjectionEventsBased(subscriptionsState, shoppingCartCommandBus, storeA)).withDispatcher(BlockingDispatcher.projections), "ShoppingCartsListProjectionEventsBased")
    val shoppingCartsListProjectionAggregatesBased = system.actorOf(Props(new ShoppingCartsListProjectionAggregatesBased(subscriptionsState, storeB)).withDispatcher(BlockingDispatcher.projections), "ShoppingCartsListProjectionAggregatesBased")

    eventBusActor ! EventsBusActor.RegisterSubscribers(List(shoppingCartsListProjectionEventsBased, shoppingCartsListProjectionAggregatesBased))

    // One per system: asks owners to re-publish what waits in the outbox (D8).
    val outboxPoller = system.actorOf(Props(new OutboxPollerActor(eventStoreState, eventBusActor)), "outboxPoller")


    def shoppingCartCommand(command: AnyRef): Aggregate[ShoppingCart]= {
      val result = shoppingCartCommandBus.askFor[CustomCommandResponse[_]](command)
      val success = result.asInstanceOf[SuccessResponse]

      val shoppingCartTry = shoppingCartCommandBus.askFor[Try[Aggregate[ShoppingCart]]](GetAggregate(success.aggregateId))
      shoppingCartTry.get
    }

    def getShoppingCartForVersion(aggregateId: AggregateId, aggregateVersion: AggregateVersion): Aggregate[ShoppingCart] = {
      val shoppingCartTry = shoppingCartCommandBus.askFor[Try[Aggregate[ShoppingCart]]](GetAggregateForVersion(aggregateId, aggregateVersion))
      shoppingCartTry.get
    }
  }



  Feature("Aggregate storing and getting with event sourcing") {

    Scenario("Creation and modification of shopping cart aggregate") {

      val fixture = new Fixture
      import fixture._

      step("Create shopping cart")

      var shoppingCartA = shoppingCartCommand(CreateShoppingCart(None, userId,"Groceries"))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(1), Some(ShoppingCart("Groceries", Vector())))

      step("Add items to cart")

      shoppingCartA = shoppingCartCommand(AddItem(userId, shoppingCartA.id, AggregateVersion(1), "apples"))
      shoppingCartA = shoppingCartCommand(AddItem(userId, shoppingCartA.id, AggregateVersion(2), "oranges"))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(3), Some(ShoppingCart("Groceries", Vector(Item(1, "apples"), Item(2, "oranges")))))

      step("Remove items from cart")

      shoppingCartA = shoppingCartCommand(RemoveItem(userId, shoppingCartA.id, AggregateVersion(3), 1))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(4), Some(ShoppingCart("Groceries", Vector(Item(2, "oranges")))))


      Thread.sleep(500) // Projections are eventually consistent, so let's wait until they are consistent

      step("Undo removing items from cart")

      shoppingCartA = shoppingCartCommand(UndoShoppingCartChange(userId, shoppingCartA.id, AggregateVersion(4), 1))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(5), Some(ShoppingCart("Groceries", Vector(Item(1, "apples"), Item(2, "oranges")))))

      step("Remove different items from cart")

      shoppingCartA = shoppingCartCommand(RemoveItem(userId, shoppingCartA.id, AggregateVersion(5), 2))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(6), Some(ShoppingCart("Groceries", Vector(Item(1, "apples")))))

      step("Duplicate some previous cart")

      var shoppingCartB = shoppingCartCommand(DuplicateShoppingCart(userId, shoppingCartA.id, AggregateVersion(3)))
      shoppingCartB.id mustNot be(shoppingCartA.id)
      shoppingCartB mustBe Aggregate(shoppingCartB.id, AggregateVersion(1), Some(ShoppingCart("Groceries", Vector(Item(1, "apples"), Item(2, "oranges")))))

      shoppingCartB = shoppingCartCommand(AddItem(userId, shoppingCartB.id, AggregateVersion(1), "tomatoes"))
      shoppingCartB mustBe Aggregate(shoppingCartB.id, AggregateVersion(2), Some(ShoppingCart("Groceries", Vector(Item(1, "apples"), Item(2, "oranges"), Item(3, "tomatoes")))))

      Then("We can get old version of shopping cart A")
      shoppingCartA = getShoppingCartForVersion(shoppingCartA.id, AggregateVersion(4))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(4), Some(ShoppingCart("Groceries", Vector(Item(2, "oranges")))))

      Thread.sleep(500) // time to cleanup
    }


    Scenario("Create multiple carts at once") {

      val fixture = new Fixture
      import fixture._

      multipleCartCreatorSaga.askFor[MultipleCartCreatorSagaResponse](CreateMultipleCarts(userId, "My special cart", 100), 60.seconds) match {
        case CartsCreated(carts) => carts.size mustBe 100
        case other => fail("Not created: " + other)
      }
    }

    Scenario("Fail to create multiple carts at once") {

      val fixture = new Fixture
      import fixture._

      // Will not be able to create cart ending with M 4
      multipleCartCreatorSaga.askFor[MultipleCartCreatorSagaResponse](CreateMultipleCarts(userId, "My special cart M", 5)) mustBe
        a[CartsCreationFailure]
    }


    Scenario("History rewrite") {

      step("Create shopping cart")


      val fixture = new Fixture
      import fixture._


      var shoppingCartA = shoppingCartCommand(CreateShoppingCart(None, userId,"Groceries"))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(1), Some(ShoppingCart("Groceries", Vector())))

      step("Add items to cart")

      shoppingCartA = shoppingCartCommand(AddItem(userId, shoppingCartA.id, AggregateVersion(1), "apples"))
      shoppingCartA = shoppingCartCommand(AddItem(userId, shoppingCartA.id, AggregateVersion(2), "oranges"))
      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(3), Some(ShoppingCart("Groceries", Vector(Item(1, "apples"), Item(2, "oranges")))))


      step("Change cart name")

      shoppingCartA = shoppingCartCommand(RewriteCartName(userId, shoppingCartA.id, AggregateVersion(3), "anonimized"))

      shoppingCartA mustBe Aggregate(shoppingCartA.id, AggregateVersion(4), Some(ShoppingCart("anonimized", Vector(Item(1, "apples"), Item(2, "oranges")))))
    }

  }

}
