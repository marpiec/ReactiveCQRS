package io.reactivecqrs.core.projection

import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.core.eventbus.EventsBusActor.MessageAck
import io.reactivecqrs.core.projection.SubscribableProjectionActor.{CancelProjectionSubscriptions, MaxHeldUpdates, ProjectionSubscriptionsCancelled, RenewSubscription, SubscribedForProjectionUpdates, SubscriptionUpdated}
import io.reactivecqrs.core.util.Backoff
import io.reactivecqrs.testkit.{CommonSpec, TestIds}
import org.apache.pekko.actor.{ActorRef, Props}
import org.apache.pekko.testkit.TestProbe

import scala.concurrent.duration._

case class PushedNote(text: String)
case class PushedNoteWritten(text: String) extends Event[PushedNote]
case class SubscribeToTexts(subscriptionId: String, listener: ActorRef, filter: String => Option[String])

/** Pushes each written text to its subscribers; its listener fails after pushing, as many times as `failures` says.
  * `early`: it pushes in its first part, outside the transaction (F262). */
class PushingProjection(val subscriptionsState: SubscriptionsState, failures: AtomicInteger, parallel: Int, early: Boolean = false)
  extends SubscribableProjectionActor(options = ProjectionActorOptions.DEFAULT.withRetries(Backoff(20.millis, 50.millis, maxAttempts = 5))
    .copy(parallelUpdateProcessing = parallel)) {

  private def push(events: Seq[EventInfo[PushedNote]]): Unit = events.foreach(_.event match {
    case PushedNoteWritten(text) => sendUpdate(text)
    case _ => ()
  })

  protected val listeners = List(EventsListener[PushedNote] { (_, events) =>
    if (early) push(events)
    _ => {
      if (!early) push(events)
      if (failures.getAndDecrement() > 0) throw new IllegalStateException("listener failed after pushing")
    }
  })

  override protected def receiveSubscriptionRequest: Receive = {
    case SubscribeToTexts(subscriptionId, listener, filter) => handleSubscribe[String, String](subscriptionId, listener, filter)
  }

  override protected def receiveQuery: Receive = PartialFunction.empty

  override protected val projectionName: String = "PushingProjection"
}

// F161: a subscribable projection pushes what its transaction committed, to each subscription on its own.
class SubscribablePushSpec extends CommonSpec {

  private val noteType = AggregateType.of[PushedNote]

  private class Fixture(failures: Int = 0, parallel: Int = 0, early: Boolean = false) {
    val bus = TestProbe()
    val projection: ActorRef = system.actorOf(Props(new PushingProjection(new MemorySubscriptionsState, new AtomicInteger(failures), parallel, early)))

    def subscribe(subscriptionId: String, listener: TestProbe, filter: String => Option[String] = Some(_)): Unit = {
      projection ! SubscribeToTexts(subscriptionId, listener.ref, filter)
      listener.expectMsg(3.seconds, SubscribedForProjectionUpdates(subscriptionId))
    }

    def written(text: String): AggregateId = {
      val id = AggregateId(TestIds.aggregate())
      bus.send(projection, IdentifiableEvents[PushedNote](noteType, id, Seq(EventInfo[PushedNote](AggregateVersion(1), PushedNoteWritten(text), UserId(1), Instant.now))))
      bus.fishForSpecificMessage(5.seconds) { case MessageAck(_, `id`, _, _) => () }
      id
    }
  }

  Feature("Pushes to the subscriptions of a subscribable projection (F161)") {

    Scenario("an update is pushed once its transaction has committed: the attempts that rolled back push nothing") {
      val f = new Fixture(failures = 2)
      val listener = TestProbe()
      f.subscribe("s-1", listener)

      f.written("hello")

      listener.expectMsg(3.seconds, SubscriptionUpdated("s-1", "hello"))
      listener.expectNoMessage(300.millis)
    }

    Scenario("the same with listeners in parallel, on threads of their own") {
      val f = new Fixture(failures = 2, parallel = 2)
      val listener = TestProbe()
      f.subscribe("s-1", listener)

      f.written("hello")

      listener.expectMsg(3.seconds, SubscriptionUpdated("s-1", "hello"))
      listener.expectNoMessage(300.millis)
    }

    Scenario("F262 an update pushed in a listener's first part, outside its transaction, is pushed once, after the commit") {
      val f = new Fixture(failures = 2, early = true)
      val listener = TestProbe()
      f.subscribe("s-1", listener)

      f.written("hello")

      listener.expectMsg(3.seconds, SubscriptionUpdated("s-1", "hello"))
      listener.expectNoMessage(300.millis)
    }

    Scenario("a filter that throws keeps the update from no other subscription") {
      val f = new Fixture
      val (quiet, failing) = (TestProbe(), TestProbe())
      f.subscribe("quiet", quiet)
      f.subscribe("failing", failing, _ => throw new IllegalStateException("filter failed"))

      f.written("hello")

      quiet.expectMsg(3.seconds, SubscriptionUpdated("quiet", "hello"))
      failing.expectNoMessage(300.millis)
    }

    Scenario("a subscription id used again replaces its subscription: the newest listener gets each update once, the one before is told it is cancelled") {
      val f = new Fixture
      val (first, second) = (TestProbe(), TestProbe())
      f.subscribe("s", first)
      f.subscribe("s", second)
      first.expectMsg(3.seconds, ProjectionSubscriptionsCancelled(List("s")))

      f.written("hello")

      second.expectMsg(3.seconds, SubscriptionUpdated("s", "hello"))
      second.expectNoMessage(300.millis)
      first.expectNoMessage(100.millis)
    }
  }

  Feature("The switch to a new build (F406)") {

    /** A projection that serves `listener` as "s", and the one that replaces it, told so as a supervisor tells them; `late`:
      * the one replaced is told by the test. */
    class Switch(within: FiniteDuration = 1.minute, late: Boolean = false) {
      val (old, fresh) = (new Fixture, new Fixture)
      val (listener, supervisor) = (TestProbe(), TestProbe())
      old.subscribe("s", listener)
      fresh.projection ! Replaces(old.projection, within)
      fresh.projection ! Activate
      def replaceOld(): Unit = {
        supervisor.send(old.projection, ReplacedBy(fresh.projection))
        supervisor.expectMsg(3.seconds, HandedOver)
      }
      if (!late) replaceOld()
      def pushed(texts: String*): Unit = texts.foreach(text => listener.expectMsg(3.seconds, SubscriptionUpdated("s", text)))
    }

    Scenario("the old one pushes what it still gets, then the new one what it had meanwhile, in order") {
      val s = new Switch
      s.fresh.written("two")
      s.fresh.written("three")
      s.listener.expectNoMessage(200.millis)
      s.old.written("one")
      s.old.written("two") // both had it: it comes twice
      s.pushed("one", "two")

      s.old.projection ! Retire(Some(s.fresh.projection))

      s.pushed("two", "three")
      s.fresh.written("four")
      s.pushed("four")
      s.listener.expectNoMessage(200.millis)
    }

    Scenario("one that stops by itself, or runs on past the limit, keeps no update waiting") {
      val stopped = new Switch
      stopped.fresh.written("one")
      system.stop(stopped.old.projection)
      stopped.pushed("one")

      val early = new Switch(late = true) // before it handed its subscriptions over
      early.listener.send(early.fresh.projection, RenewSubscription("s"))
      early.listener.expectNoMessage(200.millis)
      system.stop(early.old.projection)
      early.listener.expectMsg(3.seconds, ProjectionSubscriptionsCancelled(List("s"))) // so it subscribes again

      val endless = new Switch(within = 500.millis)
      endless.fresh.written("one")
      endless.pushed("one")
      endless.old.written("late") // the new one pushes for it now, and an earlier state must not come last
      endless.fresh.written("two")
      endless.pushed("two")
      endless.listener.expectNoMessage(200.millis)
    }

    Scenario("a subscription made after the switch gets its updates at once; one cancelled gets no more of either") {
      val s = new Switch
      val other = TestProbe()
      s.fresh.subscribe("other", other)
      s.fresh.written("one")
      other.expectMsg(3.seconds, SubscriptionUpdated("other", "one"))

      s.listener.send(s.fresh.projection, CancelProjectionSubscriptions(List("s")))
      s.listener.expectMsg(3.seconds, ProjectionSubscriptionsCancelled(List("s")))
      s.old.written("two")
      s.old.projection ! Retire(Some(s.fresh.projection))
      s.fresh.written("three")
      s.listener.expectNoMessage(300.millis)
      other.expectMsg(3.seconds, SubscriptionUpdated("other", "three"))
      other.expectNoMessage(200.millis)
    }

    Scenario("what is asked of the new one before the subscriptions came to it holds: a renewal is not refused, a cancelled one stays so, one made again is its own") {
      val s = new Switch(late = true)
      val (cancelled, again) = (TestProbe(), TestProbe())
      s.old.subscribe("cancelled", cancelled)
      s.old.subscribe("again", again)
      s.listener.send(s.fresh.projection, RenewSubscription("s"))
      cancelled.send(s.fresh.projection, CancelProjectionSubscriptions(List("cancelled")))
      cancelled.expectMsg(3.seconds, ProjectionSubscriptionsCancelled(List("cancelled")))
      TestProbe().send(s.fresh.projection, CancelProjectionSubscriptions(List("s"))) // F241: not its listener
      s.fresh.subscribe("again", again, text => Some("new " + text))

      s.replaceOld()
      s.old.projection ! Retire(Some(s.fresh.projection))
      s.fresh.written("one")

      s.pushed("one") // and no ProjectionSubscriptionsCancelled before it
      again.expectMsg(3.seconds, SubscriptionUpdated("again", "new one"))
      Seq(cancelled, again, s.listener).foreach(_.expectNoMessage(200.millis))
    }

    Scenario("at most MaxHeldUpdates updates wait: then the new one pushes them and waits no longer") {
      val s = new Switch
      val id = AggregateId(TestIds.aggregate())
      s.fresh.bus.send(s.fresh.projection, IdentifiableEvents[PushedNote](noteType, id, (1 to MaxHeldUpdates).map(v =>
        EventInfo[PushedNote](AggregateVersion(v), PushedNoteWritten(v.toString), UserId(1), Instant.now))))
      s.pushed((1 to MaxHeldUpdates).map(_.toString): _*)
      s.fresh.written("next")
      s.pushed("next")
    }

    Scenario("one replaced again before the one before it stopped pushes what waited, and the last one has every subscription") {
      val s = new Switch
      s.fresh.written("one")
      val last = new Fixture
      last.projection ! Replaces(s.fresh.projection, 1.minute)
      last.projection ! Activate
      s.supervisor.send(s.fresh.projection, ReplacedBy(last.projection))
      s.supervisor.expectMsg(3.seconds, HandedOver)
      last.written("two")
      s.fresh.projection ! Retire(Some(last.projection))
      s.pushed("one", "two")
      last.written("three")
      s.pushed("three")
    }
  }
}
