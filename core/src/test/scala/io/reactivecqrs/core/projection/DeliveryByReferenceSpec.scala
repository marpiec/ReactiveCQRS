package io.reactivecqrs.core.projection

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, SpaceId, UserId}
import io.reactivecqrs.core.aggregate.AggregateRestorer
import io.reactivecqrs.core.delivery.DeliveryContents
import io.reactivecqrs.core.eventbus.EventsBusActor._
import io.reactivecqrs.core.eventstore.{MemoryEventStoreState, NewEvents}
import io.reactivecqrs.core.util.Backoff
import io.reactivecqrs.testkit.{CommonSpec, TestIds}
import org.apache.pekko.actor.{ActorRef, Props}
import org.apache.pekko.testkit.TestProbe
import scalikejdbc.DBSession

import scala.concurrent.duration._

case class Scroll(lines: Vector[String])
case class ScrollStarted(line: String) extends FirstEvent[Scroll] { def spaceId: SpaceId = SpaceId(0) }
case class ScrollLineAdded(line: String) extends Event[Scroll]
case class ScrollRestated(lines: Vector[String]) extends FirstEvent[Scroll] { def spaceId: SpaceId = SpaceId(0) }
case class UnreadScroll(text: String) // no node of the spec has a reader of it
case class UnreadScrollChanged() extends Event[UnreadScroll]

case object GetScrolls

/** What each of its listeners was given: the versions, and the lines of the events or of the state. */
class ScrollsProjection(val subscriptionsState: SubscriptionsState) extends ProjectionActor(ProjectionActorOptions.DEFAULT.withRetries(Backoff(20.millis, 50.millis, maxAttempts = 3))) {
  private var taken = Vector[(String, Seq[Int], Seq[String])]()
  private def linesOf(events: Seq[EventInfo[Scroll]]): Seq[String] =
    events.map(_.event).collect { case ScrollStarted(line) => line; case ScrollLineAdded(line) => line; case ScrollRestated(lines) => lines.mkString("+") }

  protected val listeners = List(
    EventsListener.noDBSession[Scroll] { (_, events) => taken :+= (("events", events.map(_.version.asInt), linesOf(events))) },
    AggregateListener.noDBSession[Scroll] { (_, version, _, scroll) => taken :+= (("state", Seq(version.asInt), scroll.map(_.lines).getOrElse(Nil))) },
    AggregateWithEventsListener.noDBSession[Scroll] { (_, _, scroll, events) =>
      taken :+= (("both", events.map(_.version.asInt), scroll.map(_.lines).getOrElse(Nil) ++ linesOf(events)))
    },
    EventsListener.noDBSession[UnreadScroll] { (_, _) => () })
  override protected def receiveQuery: Receive = { case GetScrolls => sender() ! taken }
  override protected val projectionName: String = "ScrollsProjection"
}

// F365: a delivery too large for a message between nodes comes with its versions only; the projection reads the rest.
class DeliveryByReferenceSpec extends CommonSpec {

  private val scrollType = AggregateType.of[Scroll]

  /** A store that loses its connection for the next `outage` reads. */
  private class Store extends MemoryEventStoreState {
    val outage = new AtomicInteger()
    val reads = new AtomicInteger()
    @volatile var broken = false // for a reason of its own, not the database's
    override def readPart[R](aggregateId: AggregateId, from: AggregateVersion, to: AggregateVersion, maxBytes: Long): Seq[(EventInfo[R], Int)] = {
      reads.incrementAndGet()
      if (broken) throw new IllegalStateException("cannot be read")
      if (outage.getAndDecrement() > 0) throw new java.sql.SQLException("connection lost", "08006")
      super.readPart(aggregateId, from, to, maxBytes)
    }
  }

  private class Fixture {
    val store = new Store
    private val handlers: (UserId, Instant, Scroll) => PartialFunction[Any, Scroll] = (_, _, scroll) => {
      case ScrollStarted(line) => Scroll(Vector(line))
      case ScrollLineAdded("unreadable") => throw new IllegalStateException("no such line")
      case ScrollLineAdded(line) => Scroll(scroll.lines :+ line)
      case ScrollRestated(lines) => Scroll(lines)
    }
    DeliveryContents(system).register(scrollType, store, new AggregateRestorer[Scroll](store, handlers, () => Scroll(Vector())))
    val bus = TestProbe()
    val projection: ActorRef = system.actorOf(Props(new ScrollsProjection(new MemorySubscriptionsState)))
    bus.send(projection, GetSubscriptionRequests(projection))
    bus.expectMsgType[SubscriptionRequests](3.seconds)

    val id = AggregateId(TestIds.aggregate())
    def stored(events: Event[Scroll]*): Unit = events.foreach { event =>
      val version = store.readEventsRange[Scroll](id, AggregateVersion(1), AggregateVersion(1000)).size
      store.localTx((session: DBSession) => store.persistEvents(id, NewEvents[Scroll](UserId(1), AggregateVersion(version), Instant.now, Seq(event)))(session)).get
    }
    def reference(kind: DeliveryKind, from: Int, to: Int): Unit =
      bus.send(projection, DeliveryByReference(scrollType, id, AggregateVersion(from), AggregateVersion(to), kind))
    def events(version: Int, line: String): Unit =
      bus.send(projection, IdentifiableEvents[Scroll](scrollType, id, Seq(EventInfo[Scroll](AggregateVersion(version), ScrollLineAdded(line), UserId(1), Instant.now))))
    def answer(): Any = bus.receiveOne(5.seconds) match {
      case MessageAck(_, `id`, versions, kind) => (kind, versions.map(_.asInt))
      case MessageFailed(_, _, _, error, _) => error
      case RequestRepublish(_, _, `id`, from) => "again from " + from.asInt
      case other => other
    }
    def taken: Seq[(String, Seq[Int], Seq[String])] = projection.askFor[Vector[(String, Seq[Int], Seq[String])]](GetScrolls, 3.seconds)
  }

  Feature("Deliveries by reference (F365)") {

    Scenario("each kind of listener is given what the versions stand for") {
      val f = new Fixture
      f.stored(ScrollStarted("a"), ScrollLineAdded("b"), ScrollLineAdded("c"))
      f.reference(EventsDelivery, 1, 2)
      f.answer() mustBe ((EventsDelivery, Seq(1, 2)))
      f.reference(AggregatesDelivery, 1, 2) // the state at version 2, though the store has version 3
      f.answer() mustBe ((AggregatesDelivery, Seq(1, 2)))
      f.reference(AggregatesWithEventsDelivery, 1, 3)
      f.answer() mustBe ((AggregatesWithEventsDelivery, Seq(1, 2, 3)))
      f.taken mustBe Seq(("events", Seq(1, 2), Seq("a", "b")), ("state", Seq(2), Seq("a", "b")), ("both", Seq(1, 2, 3), Seq("a", "b", "c", "a", "b", "c")))
    }

    Scenario("a delivery that arrives while the one before it is read waits for it, and is no gap") {
      val f = new Fixture
      f.stored(ScrollStarted("a"), ScrollLineAdded("b"))
      f.reference(EventsDelivery, 1, 1)
      f.events(2, "b")
      Seq(f.answer(), f.answer()) mustBe Seq((EventsDelivery, Seq(1)), (EventsDelivery, Seq(2))) // nothing asked from the owner
      f.taken.flatMap(_._3) mustBe Seq("a", "b")
    }

    Scenario("one applied before is acknowledged without a read") {
      val f = new Fixture
      f.stored(ScrollStarted("a"))
      f.reference(EventsDelivery, 1, 1)
      f.answer() mustBe ((EventsDelivery, Seq(1)))
      f.store.reads.set(0)
      f.reference(EventsDelivery, 1, 1)
      f.answer() mustBe ((EventsDelivery, Seq(1)))
      f.store.reads.get mustBe 0
    }

    Scenario("a read that the database refuses is tried again, and records no failure") {
      val f = new Fixture
      f.stored(ScrollStarted("a"))
      f.store.outage.set(3)
      f.reference(EventsDelivery, 1, 1)
      f.answer() mustBe ((EventsDelivery, Seq(1)))
      f.projection.askFor[ProjectionStatus](GetProjectionStatus, 3.seconds).failures mustBe empty
    }

    Scenario("F376 one that cannot be read, of versions applied in part, fails at the first version not applied, and a retry applies that one") {
      val f = new Fixture
      f.stored(ScrollStarted("a"), ScrollLineAdded("b"), ScrollLineAdded("c"), ScrollLineAdded("d"), ScrollLineAdded("e"))
      f.reference(EventsDelivery, 1, 4)
      f.answer() mustBe ((EventsDelivery, Seq(1, 2, 3, 4)))
      f.store.broken = true
      f.reference(EventsDelivery, 3, 5)
      f.answer().toString must include ("cannot be read")
      f.projection.askFor[ProjectionStatus](GetProjectionStatus, 3.seconds).failures.map(_.version.asInt) mustBe Seq(5)
      f.store.broken = false
      f.bus.send(f.projection, RetryFailedSubscription(f.id))
      f.bus.fishForMessage(5.seconds) { case RequestRepublish(_, _, _, from) => from == AggregateVersion(5); case _ => false }
      f.events(5, "e")
      f.bus.fishForMessage(5.seconds) { case _: MessageAck => true; case _ => false }
      f.taken.flatMap(_._3) mustBe Seq("a", "b", "c", "d", "e")
    }

    Scenario("one whose versions were squashed meanwhile is asked from the owner again") {
      val f = new Fixture
      f.stored(ScrollStarted("a"), ScrollLineAdded("b"))
      f.store.deletePublished(f.id, Seq(1, 2).map(AggregateVersion(_)))
      f.store.squash[Scroll](f.id, AggregateVersion(2), ScrollRestated(Vector("a", "b")), UserId(1), None, Nil) mustBe Right(())
      f.reference(AggregatesWithEventsDelivery, 1, 2)
      f.answer() mustBe MessageGone(f.projection, f.id, Seq(1, 2).map(AggregateVersion(_)), AggregatesWithEventsDelivery) // F379: the bus waits for it no longer
      f.answer() mustBe "again from 1"
      f.bus.send(f.projection, DeliveryByReference(scrollType, f.id, AggregateVersion(2), AggregateVersion(2), AggregatesWithEventsDelivery, startsAtSquash = true))
      f.answer() mustBe ((AggregatesWithEventsDelivery, Seq(2)))
      f.taken mustBe Seq(("both", Seq(2), Seq("a", "b", "a+b")))
    }

    Scenario("an aggregate that cannot be restored, or whose type this node has no reader of, is a recorded failure that says so") {
      val f = new Fixture
      f.stored(ScrollStarted("a"), ScrollLineAdded("unreadable"))
      f.reference(AggregatesDelivery, 1, 2)
      f.answer().toString must include ("no such line")

      f.bus.send(f.projection, DeliveryByReference(AggregateType.of[UnreadScroll], f.id, AggregateVersion(1), AggregateVersion(1), EventsDelivery))
      f.answer().toString must include ("this node has no command bus of " + AggregateType.of[UnreadScroll].typeName)
      f.projection.askFor[ProjectionStatus](GetProjectionStatus, 3.seconds).failures.map(_.version.asInt) mustBe Seq(1, 1)
    }

    Scenario("a delivery that removes its aggregate, or with a hole, is never replaced by a reference") {
      val info = EventInfo[Scroll](AggregateVersion(1), ScrollStarted("a"), UserId(1), Instant.now)
      DeliveryByReference.of(AggregateWithType[Scroll](scrollType, AggregateId(1), AggregateVersion(1), Seq(AggregateVersion(1)), None)) mustBe None
      // F385: large events that leave no state are what the delivery brings; no removal for good is among them.
      DeliveryByReference.of(AggregateWithTypeAndEvents[Scroll](scrollType, AggregateId(1), None, Seq(info))) mustBe
        Some(DeliveryByReference(scrollType, AggregateId(1), AggregateVersion(1), AggregateVersion(1), AggregatesWithEventsDelivery, oldestAt = Some(info.timestamp)))
      DeliveryByReference.of(IdentifiableEvents[Scroll](scrollType, AggregateId(1), Seq(info, info.copy(version = AggregateVersion(3))))) mustBe None
      DeliveryByReference.of(IdentifiableEvents[Scroll](scrollType, AggregateId(1), Seq(info), startsAtSquash = true)) mustBe
        Some(DeliveryByReference(scrollType, AggregateId(1), AggregateVersion(1), AggregateVersion(1), EventsDelivery, startsAtSquash = true, Some(info.timestamp)))
    }
  }
}
