package io.reactivecqrs.core.delivery

import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger

import io.reactivecqrs.api.{AggregateType, AggregateVersion}
import io.reactivecqrs.api.id.AggregateId
import io.reactivecqrs.core.delivery.OutboxPollerActor.{GetOutboxStatus, OutboxStatus, Poll}
import io.reactivecqrs.core.eventbus.EventsBusActor.Republish
import io.reactivecqrs.core.eventstore.{MemoryEventStoreState, WaitingInOutbox}
import io.reactivecqrs.testkit.{CommonSpec, LogCapture, TestIds}
import org.apache.pekko.actor.Props
import org.apache.pekko.testkit.TestProbe

import scala.concurrent.duration._

case class PolledNote(text: String)

// The poller's own bookkeeping, against an outbox that holds what the test says; its timing is RedeliveryPolicySpec's.
class OutboxPollerActorSpec extends CommonSpec {

  private val noteType = AggregateType.of[PolledNote]

  Feature("The outbox status") {

    Scenario("F403 an aggregate the walk through the outbox comes back to is not re-published again before its time") {
      val before = Instant.now.minusSeconds(3600)
      val rows = (1 to 3).map(_ => WaitingInOutbox(noteType, AggregateId(TestIds.aggregate()), AggregateVersion(1), before))
      val n = new AtomicInteger()
      val outbox = new MemoryEventStoreState {
        override def readOutbox(limit: Int, newest: Int, walk: Int, timeout: FiniteDuration): Seq[WaitingInOutbox] =
          rows.take(Seq(3, 2, 1, 3)(n.getAndIncrement()))
      }
      val bus = TestProbe()
      val poller = system.actorOf(Props(new OutboxPollerActor(outbox, bus.ref, OutboxPollerOptions(
        firstPollAfter = 1.hour, pollInterval = 1.hour, maxTracked = 2))))
      for (count <- Seq(3, 2, 1, 3)) {
        poller ! Poll
        awaitAssert(poller.askFor[OutboxStatus](GetOutboxStatus, 3.seconds).waiting mustBe count, 3.seconds, 20.millis)
      }
      bus.receiveN(3, 3.seconds)
      bus.expectNoMessage(200.millis)
    }

    Scenario("counts every aggregate waiting at the last poll, also those postponed beyond a poll's re-publications (F169)") {
      val before = Instant.now.minusSeconds(3600) // written before the poller started: each is due at once
      val waiting = (1 to 5).map(_ => WaitingInOutbox(noteType, AggregateId(TestIds.aggregate()), AggregateVersion(1), before))
      val outbox = new MemoryEventStoreState {
        override def readWaitingInOutbox(limit: Int): Seq[WaitingInOutbox] = waiting.take(limit)
      }
      val bus = TestProbe()
      val poller = system.actorOf(Props(new OutboxPollerActor(outbox, bus.ref, OutboxPollerOptions(firstPollAfter = 1.hour,
        pollInterval = 1.hour, redelivery = RedeliveryPolicy.Options(maxRepublishPerPoll = 2)))))

      poller ! Poll
      bus.receiveN(2, 3.seconds).collect { case r: Republish => r.aggregateId } must have size 2
      bus.expectNoMessage(200.millis)

      poller.askFor[OutboxStatus](GetOutboxStatus, 3.seconds).waiting mustBe 5
    }

    Scenario("F260 beyond the aggregates tracked, the newest are read too: those that wait longest cannot hide a newer one") {
      val before = Instant.now.minusSeconds(3600)
      val waiting = (1 to 5).map(i => WaitingInOutbox(noteType, AggregateId(TestIds.aggregate()), AggregateVersion(1), before.plusSeconds(i)))
      val outbox = new MemoryEventStoreState {
        override def readWaitingInOutbox(limit: Int): Seq[WaitingInOutbox] = waiting.take(limit)
      }
      val bus = TestProbe()
      val poller = system.actorOf(Props(new OutboxPollerActor(outbox, bus.ref, OutboxPollerOptions(firstPollAfter = 1.hour,
        pollInterval = 1.hour, maxTracked = 4))))

      poller ! Poll
      bus.receiveN(5, 3.seconds).collect { case r: Republish => r.aggregateId }.toSet mustBe waiting.map(_.aggregateId).toSet
    }
  }

  Feature("A read that fails") {

    Scenario("F383 is in the status, since the first one, until a read gives a result") {
      val failing = new java.util.concurrent.atomic.AtomicBoolean(true)
      val outbox = new MemoryEventStoreState {
        override def readWaitingInOutbox(limit: Int): Seq[WaitingInOutbox] =
          if (failing.get()) throw new java.sql.SQLException("no space left on device", "53100") else Nil
      }
      val poller = system.actorOf(Props(new OutboxPollerActor(outbox, TestProbe().ref, OutboxPollerOptions(firstPollAfter = 1.hour, pollInterval = 1.hour))))
      def unread = poller.askFor[OutboxStatus](GetOutboxStatus, 3.seconds).unread
      unread mustBe None
      poller ! Poll
      awaitAssert(unread.map(_.kind) mustBe Some(Some("NO_SPACE")), 3.seconds, 20.millis)
      val first = unread.get
      first.error must include("53100")
      poller ! Poll
      Thread.sleep(100)
      unread.get.since mustBe first.since
      failing.set(false)
      poller ! Poll
      awaitAssert(unread mustBe None, 3.seconds, 20.millis)
    }
  }

  Feature("A read that does not end") {

    Scenario("F186 is given up after the read timeout: the poller logs it and reads again, and a late result is ignored") {
      val reads = new AtomicInteger()
      val hanging = new CountDownLatch(1)
      val outbox = new MemoryEventStoreState {
        override def readWaitingInOutbox(limit: Int): Seq[WaitingInOutbox] = {
          if (reads.incrementAndGet() == 1) hanging.await() // a connection that no longer answers
          Nil
        }
      }
      val capture = new LogCapture(system)
      try {
        val poller = system.actorOf(Props(new OutboxPollerActor(outbox, TestProbe().ref,
          OutboxPollerOptions(firstPollAfter = 1.hour, pollInterval = 1.hour, readTimeout = 300.millis))))
        poller ! Poll
        awaitAssert(reads.get mustBe 1, 3.seconds, 20.millis)
        poller ! Poll
        reads.get mustBe 1 // not yet given up
        Thread.sleep(400)
        poller ! Poll
        awaitAssert(reads.get mustBe 2, 3.seconds, 20.millis)
        awaitAssert(poller.askFor[OutboxStatus](GetOutboxStatus, 3.seconds).unread mustBe None, 3.seconds, 20.millis) // the second read ended
        awaitAssert(capture.containing("did not end in") must not be empty, 3.seconds, 50.millis)
      } finally {
        hanging.countDown()
        capture.close()
      }
    }
  }
}
