package io.reactivecqrs.core.eventbus

import java.time.Instant

import org.apache.pekko.actor.{Actor, ActorRef, CoordinatedShutdown, Stash, Status, Terminated}
import org.apache.pekko.cluster.Cluster
import io.reactivecqrs.api._
import io.reactivecqrs.api.id.AggregateId
import io.reactivecqrs.core.cluster.{MessageSize, Readiness, Singletons, SizeEstimate}
import io.reactivecqrs.core.delivery.{RepublishOutbox, RepublishRange}
import io.reactivecqrs.core.eventbus.EventsBusActor._
import io.reactivecqrs.core.eventbus.FlowControl.SentKey
import io.reactivecqrs.core.metrics.ReactiveMetrics
import io.reactivecqrs.core.util.MyActorLogging
import org.slf4j.Logger

import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.control.NonFatal
import io.reactivecqrs.core.util.Errors


/** The messages of a node's event bus (chapters 8, 9 and 17). */
object EventsBusActor {

  /** Events of one aggregate, committed or re-published; `onlyTo` limits a re-publication to one subscriber.
    * `startsAtSquash`: a re-publication that starts at the aggregate's squash event (F98). `sizes`: the events' stored
    * sizes, for the subscribers' windows (F93, F126); none when the store does not know them. */
  case class PublishEvents[AGGREGATE_ROOT](aggregateType: AggregateType, events: Seq[EventInfo[AGGREGATE_ROOT]],
                                            aggregateId: AggregateId, aggregate: Option[AGGREGATE_ROOT], onlyTo: Option[ActorRef] = None,
                                            startsAtSquash: Boolean = false, sizes: Seq[Int] = Nil)

  /** To the publisher: every subscription has acknowledged (or failed on) these versions, so their outbox rows can go.
    * `permanentDeleteAt` is the version of a `PermanentDeleteEvent` among them: the aggregate is to be deleted for good. */
  case class PublishEventsAck(aggregateId: AggregateId, versions: Seq[AggregateVersion], permanentDeleteAt: Option[AggregateVersion] = None)


  /** What a subscription delivers. A subscriber answers per kind: each kind keeps a version of its own, so one kind's
    * acknowledgement says nothing about another kind of the same subscriber. */
  sealed trait DeliveryKind
  /** `IdentifiableEvents` */
  case object EventsDelivery extends DeliveryKind
  /** `AggregateWithType` */
  case object AggregatesDelivery extends DeliveryKind
  /** `AggregateWithTypeAndEvents` */
  case object AggregatesWithEventsDelivery extends DeliveryKind

  /** What one subscriber takes of one aggregate type, of one kind. */
  sealed trait SubscribeRequest {
    def aggregateType: AggregateType
    def subscriber: ActorRef
    def kind: DeliveryKind
  }
  // AR8: a subscription takes every event of its aggregate type; the sequence gate needs every version (no classifiers).
  /** The events of the type, for an event listener. */
  case class SubscribeForEvents(aggregateType: AggregateType, subscriber: ActorRef) extends SubscribeRequest {
    def kind: DeliveryKind = EventsDelivery
  }
  /** The states of the type's aggregates, for an aggregate listener. */
  case class SubscribeForAggregates(aggregateType: AggregateType, subscriber: ActorRef) extends SubscribeRequest {
    def kind: DeliveryKind = AggregatesDelivery
  }
  /** The states with the events, for a listener of aggregates with events. */
  case class SubscribeForAggregatesWithEvents(aggregateType: AggregateType, subscriber: ActorRef) extends SubscribeRequest {
    def kind: DeliveryKind = AggregatesWithEventsDelivery
  }

  // Start-up (D15): the host registers its subscribers; the bus asks each for its subscriptions and publishes nothing
  // until all have answered. Command buses register as the publishers of their aggregate type.

  /** From the host, once at start: every projection, saga and listener that subscribes on this node's bus. */
  case class RegisterSubscribers(subscribers: Seq[ActorRef])
  /** `registered`: the subscriber the bus asked, which the answer names: an answer may come from another actor, such as
    * a projection's supervisor behind a cluster singleton proxy (M5). */
  case class GetSubscriptionRequests(registered: ActorRef)
  /** A subscriber's answer to `GetSubscriptionRequests`: what it takes. */
  case class SubscriptionRequests(requests: Seq[SubscribeRequest], registered: ActorRef)
  /** From a command bus: it publishes the events of `aggregateType`, and re-publishes them when asked. */
  case class RegisterPublisher(aggregateType: AggregateType, publisher: ActorRef)

  // D57: a projection's supervisor adds the subscriptions of a build that starts later, and removes those of a build it
  // retires: the deliveries waiting for a removed subscriber end for it, so no outbox row waits for it. `keepOutbox`: the
  // subscriber is an instance that stopped, replaced by one subscribed already: its deliveries end without acknowledging
  // their owners, so their rows stay in the outbox and are published again to the replacement (F110). `registered`: the
  // registered subscriber the added ones belong to, which the bus asks again when they stop (M5).

  /** Adds subscriptions after the start; answered `SubscriptionsAdded`. Adding what is there already changes nothing,
    * so a sender that got no answer sends it again (C3). */
  case class AddSubscriptions(requests: Seq[SubscribeRequest], registered: Option[ActorRef] = None)
  /** The answer to `AddSubscriptions`: the subscribers whose subscriptions the bus now has. */
  case class SubscriptionsAdded(subscribers: Seq[ActorRef])
  /** Removes a subscriber's subscriptions; answered `SubscriberRemoved`. */
  case class RemoveSubscriber(subscriber: ActorRef, keepOutbox: Boolean = false)
  /** F406: removes a subscriber as `RemoveSubscriber` does, once it has answered all it was sent and all that is held for
    * it: it is sent no new event from now on, and `SubscriberRemoved` comes when it has applied (or failed) the rest. A
    * `RemoveSubscriber` sent meanwhile removes it at once. */
  case class RemoveOnceAnswered(subscriber: ActorRef)
  /** The answer to `RemoveSubscriber` and `RemoveOnceAnswered`. */
  case class SubscriberRemoved(subscriber: ActorRef)

  // From subscribers: a delivery of one kind applied (or applied before), a delivery the subscriber gave up on (D20a),
  // or a request to re-publish from a version, for a gap or a retry (D20c).

  /** F365: in place of a delivery too large for a message between nodes: the consecutive versions `from` to `to` of one
    * aggregate, whose events and state (by `kind`) the subscriber reads from the store of its own node. Projections do;
    * another actor that subscribes on the bus of another node must handle it too. `oldestAt`: when `from` was stored. */
  case class DeliveryByReference(aggregateType: AggregateType, aggregateId: AggregateId, from: AggregateVersion, to: AggregateVersion, kind: DeliveryKind,
                                 startsAtSquash: Boolean = false, oldestAt: Option[Instant] = None)

  object DeliveryByReference {
    /** The reference in place of a delivery; none for another message, and none for a delivery that removes its aggregate
      * (small by itself), whose events are not in the store for long. */
    private[core] def of(message: Any): Option[DeliveryByReference] = message match {
      case a: AggregateWithType[_] if a.aggregateRoot.isDefined && consecutive(a.events) =>
        Some(DeliveryByReference(a.aggregateType, a.id, a.events.head, a.events.last, AggregatesDelivery, a.startsAtSquash, a.oldestAt))
      case e: IdentifiableEvents[_] if stays(e.events) =>
        Some(DeliveryByReference(e.aggregateType, e.aggregateId, e.events.head.version, e.events.last.version, EventsDelivery, e.startsAtSquash, Some(e.events.head.timestamp)))
      case ae: AggregateWithTypeAndEvents[_] if stays(ae.events) => // also one whose events leave no state: they are what it brings
        Some(DeliveryByReference(ae.aggregateType, ae.id, ae.events.head.version, ae.events.last.version, AggregatesWithEventsDelivery, ae.startsAtSquash,
          Some(ae.events.head.timestamp)))
      case _ => None
    }
    private def stays(events: Seq[EventInfo[_]]): Boolean = consecutive(events.map(_.version)) && !events.exists(_.event.isInstanceOf[PermanentDeleteEvent[_]])
    private def consecutive(versions: Seq[AggregateVersion]): Boolean = versions.nonEmpty && versions.last.asInt - versions.head.asInt + 1 == versions.size
  }

  /** The subscriber applied these versions (or had applied them before). */
  case class MessageAck(subscriber: ActorRef, aggregateId: AggregateId, versions: Seq[AggregateVersion], kind: DeliveryKind)
  /** The subscriber gave up on these versions, for `error`. */
  case class MessageFailed(subscriber: ActorRef, aggregateId: AggregateId, versions: Seq[AggregateVersion], error: String, kind: DeliveryKind)
  /** The store has the versions of a `DeliveryByReference` no more (a squash came after it): the subscriber did not apply
    * them, and asks for what there is instead (`RequestRepublish`). */
  case class MessageGone(subscriber: ActorRef, aggregateId: AggregateId, versions: Seq[AggregateVersion], kind: DeliveryKind)
  /** The subscriber misses the aggregate's versions from `from` on: the owner re-publishes them to it. */
  case class RequestRepublish(subscriber: ActorRef, aggregateType: AggregateType, aggregateId: AggregateId, from: AggregateVersion)

  /** From the outbox poller (D8): ask the aggregate's owner to re-publish what waits in its outbox. */
  case class Republish(aggregateType: AggregateType, aggregateId: AggregateId)

  /** Asks the bus for its `DeliveryStatus`. */
  case object GetDeliveryStatus
  /** `waiting`: deliveries in flight; `undelivered`: the latest ones that ended at the deadline; `stopped`: subscribers
    * that stopped, whose events stay in the outbox until the next start; `held`: deliveries held for a subscriber whose
    * window was full, and `behind`: per such subscriber, the aggregates held for it (F93). `undelivered` holds the latest
    * 100, so an answer stays small enough for another node (F228); the log counts the rest. */
  case class DeliveryStatus(waiting: Int, undelivered: Seq[Undelivered], stopped: Seq[String], held: Int = 0, behind: Map[String, Int] = Map.empty)
  /** A delivery that ended at its deadline without an answer: its row stays in the outbox for the poller. */
  case class Undelivered(aggregateType: AggregateType, aggregateId: AggregateId, version: AggregateVersion, subscriber: String, kind: DeliveryKind, at: Instant)

  private case object Tick

  private val InstanceName = ".+-build-[0-9]+-[0-9]+"

  /** The name the host gave a subscriber: of a build's instance, its projection's (`Projections.start`'s `actorName`). */
  private[core] def nameOf(subscriber: ActorRef): String =
    Singletons.nameOf(if (subscriber.path.name.matches(InstanceName)) subscriber.path.parent else subscriber.path)

  // In the log the build's number stays in it.
  private def logName(subscriber: ActorRef): String = Singletons.nameOf(subscriber.path)
}

/**
  * Timing of the bus. A delivery that is neither acknowledged nor failed by `deadline` ends as undelivered (its outbox
  * row stays, so a restart delivers it again, D20b); one that waits `stallAfter` is logged once (at most
  * `stallLinesPerTick` lines per tick), and stalled deliveries are summed up every `summaryInterval`.
  *
  * Flow control (F93): a subscriber is sent at most `window` events and `windowBytes` of their stored sizes not yet
  * answered (F126); what does not fit is held, and pulled from its owners once half the window is free, at most
  * `maxPulls` aggregates at once, each counted as a part of `pullPartEvents` and `pullPartBytes` (the owners' parts); a
  * pull not answered within `pullTimeout` is asked again.
  *
  * At start (F188), a registered subscriber that has not answered within `registrationTimeout` is waited for no longer:
  * the bus starts, and keeps every event's outbox row until it answers.
  */
case class DeliveryOptions(deadline: FiniteDuration = 10.minutes,
                           stallAfter: FiniteDuration = 1.minute,
                           summaryInterval: FiniteDuration = 5.minutes,
                           tickInterval: FiniteDuration = 5.seconds,
                           stallLinesPerTick: Int = 10,
                           window: Int = 10000,
                           windowBytes: Long = 64L * 1024 * 1024,
                           maxPulls: Int = 100,
                           pullTimeout: FiniteDuration = 1.minute,
                           pullPartEvents: Int = 1000,
                           pullPartBytes: Long = 16L * 1024 * 1024,
                           registrationTimeout: FiniteDuration = 2.minutes)

/**
  * Routes events from their owners to the subscribers of their aggregate type and keeps one delivery per event until
  * every subscription has acknowledged or failed it (then the owner gets `PublishEventsAck`), the deadline passes, or the
  * subscriber stops. It keeps no cursor (D7): subscribers drop duplicates by version, and re-deliveries come from
  * the owners, asked by the outbox poller (D8) or by a subscriber with a gap (D20c). See docs/design/M2-delivery.md.
  */
class EventsBusActor(options: DeliveryOptions = DeliveryOptions(), eventsLogger: Option[Logger] = None) extends Actor with Stash with MyActorLogging {

  private case class EventKey(aggregateId: AggregateId, version: AggregateVersion)

  /** One subscription that a delivery waits for. */
  private case class Target(subscriber: ActorRef, kind: DeliveryKind)

  /** One event's delivery to its subscriptions: sent to those `awaiting` an answer, `held` for those whose window was
    * full (F93). `publisher` is set for full publications only: a re-publication to one subscriber never acknowledges the
    * owner, so it cannot delete outbox rows others still wait for. `incomplete` marks a delivery that some subscription
    * did not take (deadline, a stopped subscriber): its outbox row must stay. Its deadline counts from `firstSent`, a
    * stall from `lastSent`: then, or when it was sent last to a subscription it was held for. */
  private case class Delivery(aggregateType: AggregateType, publisher: Option[ActorRef], firstSent: Long, lastSent: Long, awaiting: Set[Target],
                              held: Set[Target], incomplete: Boolean, stallLogged: Boolean, permanentDelete: Boolean) {
    def waitsFor(target: Target => Boolean): Boolean = awaiting.exists(target) || held.exists(target)
    def done: Boolean = awaiting.isEmpty && held.isEmpty
    def without(target: Target => Boolean): Delivery = copy(awaiting = awaiting.filterNot(target), held = held.filterNot(target))
  }

  private val deliveries = new InFlight[EventKey, Delivery](_.firstSent, _.lastSent, d => d.awaiting.nonEmpty && !d.stallLogged, _.held.nonEmpty) // F212
  private var subscriptions = Map[AggregateType, Vector[SubscribeRequest]]()
  private var publishers = Map[AggregateType, ActorRef]()
  private var stopped = Set[ActorRef]()
  // F406: the subscribers that leave once they answered what they were sent, and who asked for it.
  private var leaving = Map[ActorRef, ActorRef]()

  private var awaitingRegistration = Set[ActorRef]()
  private var registrationRequested = false
  // M5: the registered subscribers (watched), the subscribers each answered with, and those asked since the start, every
  // tick until they answer: asked again since their subscribers stopped (a projection's singleton moved), where a new
  // answer replaces the stopped ones, or registered late (F162).
  private var registered = Set[ActorRef]()
  private var answeredWith = Map[ActorRef, Set[ActorRef]]()
  private var asking = Set[ActorRef]()
  private var lastSummary = System.nanoTime()

  // F188, F255: the registered subscribers the bus started without (they did not answer within the registration timeout,
  // or stopped before they answered). While there are any, every event keeps its outbox row; the aggregates that were
  // published meanwhile, and those published while the bus started, are re-published once they all answered, at most
  // RepublishedPerTick a tick; beyond MaxToRepublish of them, the outbox poller re-publishes the rest.
  private var unanswered = Set[ActorRef]()
  private var registrationStarted = 0L
  private val toRepublish = mutable.LinkedHashSet[(AggregateType, AggregateId)]()
  private var toRepublishOverflowed = false
  private val MaxToRepublish = 100000
  private val RepublishedPerTick = 200 // 40 a second, about the poller's own pace: each may start and restore an owner (F299)

  private val undelivered = mutable.Queue[Undelivered]()
  private val undeliveredKept = 100

  // F191: the subscriptions of aggregates whose failure was logged, oldest first, at most MaxFailuresRemembered of them.
  private val failureLogged = mutable.LinkedHashSet[(Target, AggregateId)]()
  private val MaxFailuresRemembered = 10000

  private val messageSize = MessageSize(context.system)
  private val flow = new FlowControl[ActorRef](options.window, options.windowBytes, options.maxPulls, options.pullTimeout.toNanos, options.deadline.toNanos)

  import context.dispatcher
  private val ticks = context.system.scheduler.scheduleWithFixedDelay(options.tickInterval, options.tickInterval, self, Tick)

  // D71: the node is not ready while its bus waits for its subscribers.
  Readiness(context.system).waitFor(self.path.toString)

  override def postStop(): Unit = {
    ticks.cancel()
    Readiness(context.system).done(self.path.toString)
  }

  override def receive: Receive = registering

  // ****************** START-UP (D15)

  private def registering: Receive = {
    case RegisterSubscribers(subscribers) =>
      if (!registrationRequested) registrationStarted = System.nanoTime()
      registrationRequested = true
      awaitingRegistration ++= register(subscribers) // F162: a second list adds to the first
      startIfRegistered()
    // F188: the outbox holds what is published while the bus starts; the bus keeps the aggregates only, to have them
    // re-published once it starts, and never the events and states (a start that waits long kept them all in memory).
    case PublishEvents(aggregateType, _, aggregateId, _, _, _, _) => republishLater(aggregateType, aggregateId)
    case Republish(aggregateType, aggregateId) => republishLater(aggregateType, aggregateId)
    case SubscriptionRequests(requests, registeredSubscriber) =>
      answered(registeredSubscriber, requests)
      awaitingRegistration -= registeredSubscriber
      startIfRegistered()
    case RegisterPublisher(aggregateType, publisher) => publishers += aggregateType -> publisher
    case AddSubscriptions(requests, registeredSubscriber) =>
      added(requests, registeredSubscriber)
      sender() ! SubscriptionsAdded(requests.map(_.subscriber).distinct) // C3: the sender waits for it
    case RemoveSubscriber(subscriber, keepOutbox) =>
      awaitingRegistration -= subscriber
      removeSubscriber(subscriber, keepOutbox)
      sender() ! SubscriberRemoved(subscriber)
      startIfRegistered()
    case RemoveOnceAnswered(subscriber) => // nothing was sent yet
      awaitingRegistration -= subscriber
      removeSubscriber(subscriber, keepOutbox = false)
      sender() ! SubscriberRemoved(subscriber)
      startIfRegistered()
    case GetDeliveryStatus => sender() ! status
    case Status.Failure(e) => failedToAnswer(e)
    case Terminated(subscriber) =>
      if (awaitingRegistration.contains(subscriber)) neverSubscribed(subscriber)
      awaitingRegistration -= subscriber
      stoppedOrUnregistered(subscriber)
      startIfRegistered()
    case Tick =>
      if (registrationRequested && System.nanoTime() - registrationStarted >= options.registrationTimeout.toNanos) {
        log.error("Event bus starts without the subscriptions of: " + names(awaitingRegistration) + ", which did not answer in " +
          options.registrationTimeout + "; every event keeps its outbox row until they answer, then it is re-published")
        unanswered ++= awaitingRegistration
        asking ++= awaitingRegistration
        awaitingRegistration = Set.empty
        startIfRegistered()
      } else if (registrationRequested) {
        log.warning("Event bus waits for the subscriptions of: " + names(awaitingRegistration))
        // An ask can be lost on the way, in a singleton proxy's buffer among others: it is asked again.
        awaitingRegistration.foreach(subscriber => subscriber ! GetSubscriptionRequests(subscriber))
      } else {
        log.warning("Event bus waits for RegisterSubscribers from the host; nothing is published until then")
      }
    case _ => stash()
  }

  private def names(subscribers: Set[ActorRef]): String = subscribers.map(logName).toSeq.sorted.mkString(", ")

  // F255: a registered subscriber that stopped before it answered never subscribed: nothing tells which events it takes, so
  // every event keeps its outbox row until it is removed or the node restarts.
  private def neverSubscribed(subscriber: ActorRef): Unit = {
    log.error("Subscriber " + logName(subscriber) + " stopped before it answered: it never subscribed. Every event keeps its " +
      "outbox row until it is removed (RemoveSubscriber) or the node restarts")
    unanswered += subscriber
  }

  private def republishLater(aggregateType: AggregateType, aggregateId: AggregateId): Unit =
    if (toRepublish.size < MaxToRepublish) toRepublish += aggregateType -> aggregateId
    else toRepublishOverflowed = true

  // Once every registered subscriber answered: the owners of what was kept re-publish their outboxes, a part at a time.
  private def republishKept(): Unit = if (unanswered.isEmpty && toRepublish.nonEmpty) {
    val now = toRepublish.take(RepublishedPerTick).toSeq
    now.foreach { case (aggregateType, aggregateId) => routeToPublisher(aggregateType, RepublishOutbox(aggregateId)) }
    toRepublish --= now
    if (toRepublish.isEmpty && toRepublishOverflowed) {
      log.info("Event bus had its owners re-publish what it kept; more aggregates than it remembers wait for the outbox poller")
      toRepublishOverflowed = false
    }
  }

  // A registered subscriber the bus started without answered, or was removed.
  private def noLongerUnanswered(subscriber: ActorRef): Unit = if (unanswered.contains(subscriber)) {
    unanswered -= subscriber
    if (unanswered.isEmpty) {
      log.info("Event bus has the subscriptions of every registered subscriber; what it kept is re-published")
      republishKept()
    }
  }

  /** Watches and asks the subscribers not registered yet, and returns them. */
  private def register(subscribers: Seq[ActorRef]): Set[ActorRef] = {
    val fresh = subscribers.toSet -- registered
    registered ++= fresh
    fresh.foreach { subscriber =>
      context.watch(subscriber)
      subscriber ! GetSubscriptionRequests(subscriber)
    }
    fresh
  }

  // F162: a subscriber that cannot answer (a projection's supervisor whose registry is unavailable) is asked again at the
  // next tick, like one whose answer was lost.
  private def failedToAnswer(e: Throwable): Unit =
    log.warning("Event bus asked " + logName(sender()) + " for its subscriptions and got a failure, asks again: " + Errors.describe(e))

  private def startIfRegistered(): Unit = {
    if (registrationRequested && awaitingRegistration.isEmpty) {
      log.info("Event bus started with " + subscriptions.values.map(_.size).sum + " subscriptions")
      Readiness(context.system).done(self.path.toString)
      context.become(running)
      unstashAll()
      republishKept()
    }
  }

  private def subscribe(request: SubscribeRequest): Unit = {
    context.watch(request.subscriber) // a request may name another actor than the registered subscriber
    val existing = subscriptions.getOrElse(request.aggregateType, Vector())
    if (!existing.contains(request)) {
      subscriptions += request.aggregateType -> (existing :+ request)
    }
  }

  // A registered subscriber's answer, the first or one asked for again (M5). The subscribers of its earlier answers that
  // stopped and are not in this one were replaced: they leave without acknowledging their deliveries, so the rows stay
  // in the outbox for the replacements (F110).
  private def answered(registeredSubscriber: ActorRef, requests: Seq[SubscribeRequest]): Unit = {
    asking -= registeredSubscriber
    noLongerUnanswered(registeredSubscriber)
    val now = requests.map(_.subscriber).toSet
    answeredWith.getOrElse(registeredSubscriber, Set.empty).filter(s => stopped.contains(s) && !now.contains(s))
      .foreach(replaced => removeSubscriber(replaced, keepOutbox = true))
    added(requests, Some(registeredSubscriber))
  }

  private def added(requests: Seq[SubscribeRequest], registeredSubscriber: Option[ActorRef]): Unit = {
    requests.foreach(subscribe)
    registeredSubscriber.foreach { r => answeredWith += r -> (answeredWith.getOrElse(r, Set.empty) ++ requests.map(_.subscriber)) }
  }

  // A subscriber stopped: its deliveries end (D20b). The registered subscribers that answered with it and live, such as a
  // singleton's proxy, are asked again: a projection's singleton that moved answers with its new instances (M5).
  private def stoppedOrUnregistered(subscriber: ActorRef): Unit = {
    registered -= subscriber
    val askedAgain = answeredWith.collect { case (r, subscribers) if subscribers.contains(subscriber) && r != subscriber && registered.contains(r) => r }
    subscriberStopped(subscriber, askedAgain)
    askedAgain.filterNot(asking.contains).foreach { r =>
      asking += r
      r ! GetSubscriptionRequests(r)
    }
  }

  // ****************** RUNNING

  // AR7: a message the bus fails on (a malformed one) is logged and dropped; its outbox rows stay. A restart
  // would lose every delivery and the subscriptions, and the bus would wait for a registration that never comes again.
  private def guarded(handler: Receive): Receive = {
    case message if handler.isDefinedAt(message) =>
      try handler(message) catch {
        case NonFatal(e) => log.error(e, "Event bus dropped " + message.getClass.getSimpleName + " from " + sender().path + ", which failed")
      }
  }

  private def running: Receive = guarded {
    case PublishEvents(aggregateType, events, aggregateId, aggregate, onlyTo, startsAtSquash, sizes) =>
      publish(sender(), aggregateType, aggregateId, events, aggregate, onlyTo, startsAtSquash, sizes)
    case MessageAck(subscriber, aggregateId, versions, kind) => finish(Target(subscriber, kind), aggregateId, versions, failed = None)
    case MessageFailed(subscriber, aggregateId, versions, error, kind) => finish(Target(subscriber, kind), aggregateId, versions, failed = Some(error))
    case MessageGone(subscriber, aggregateId, versions, kind) => ended(Target(subscriber, kind), aggregateId, versions, incomplete = true)
    case RequestRepublish(subscriber, aggregateType, aggregateId, from) =>
      routeToPublisher(aggregateType, RepublishRange(aggregateId, from, subscriber))
    case Republish(aggregateType, aggregateId) => routeToPublisher(aggregateType, RepublishOutbox(aggregateId))
    case RegisterPublisher(aggregateType, publisher) => publishers += aggregateType -> publisher
    case RegisterSubscribers(subscribers) =>
      val late = register(subscribers)
      asking ++= late
      if (late.nonEmpty) log.warning("Event bus registered " + late.map(logName).toSeq.sorted.mkString(", ") + " after its start: " +
        "what was published before they answer is not delivered to them. Register every subscriber in the first " +
        "RegisterSubscribers, or start a new projection with Projections.start, which builds it from the stored events")
    case SubscriptionRequests(requests, registeredSubscriber) => answered(registeredSubscriber, requests)
    case AddSubscriptions(requests, registeredSubscriber) =>
      added(requests, registeredSubscriber)
      sender() ! SubscriptionsAdded(requests.map(_.subscriber).distinct) // C3: the sender waits for it
    case RemoveSubscriber(subscriber, keepOutbox) =>
      removeSubscriber(subscriber, keepOutbox)
      sender() ! SubscriberRemoved(subscriber)
    case RemoveOnceAnswered(subscriber) =>
      leaving += subscriber -> sender()
      leaveIfAnswered(subscriber)
    case GetDeliveryStatus => sender() ! status
    case Status.Failure(e) => failedToAnswer(e)
    case Terminated(subscriber) if leaving.contains(subscriber) => leave(subscriber) // it was to stop: nothing replaces it
    case Terminated(subscriber) => stoppedOrUnregistered(subscriber)
    case Tick =>
      // F129: a registered subscriber asked since the start (its singleton moved, or registered late) is asked every
      // tick until it answers, as at the start: an ask can be lost, sent to an instance that is stopping or dropped
      // from a proxy's full buffer.
      asking.foreach(r => r ! GetSubscriptionRequests(r))
      flow.expire(System.nanoTime())
      flow.withBehind.toSeq.foreach(pull)
      leaving.keys.foreach(leaveIfAnswered)
      checkDeadlines()
      sampleLevels()
      republishKept()
  }

  // R19: the bus's levels, every tick; each subscriber's aggregates held, 0 for one not behind. F335: a managed
  // projection's under the projection's name, the instances of its builds together, so a new build adds no series.
  private def sampleLevels(): Unit = {
    val metrics = ReactiveMetrics(context.system).metrics
    metrics.gauge("reactivecqrs.bus.waiting", Map.empty, deliveries.size)
    metrics.gauge("reactivecqrs.bus.held", Map.empty, deliveries.heldSize)
    val behind = flow.status
    subscriptions.valuesIterator.flatten.map(_.subscriber).toSet.groupBy(nameOf).foreach { case (name, subscribers) =>
      metrics.gauge("reactivecqrs.bus.behind", Map("subscriber" -> name), subscribers.toSeq.flatMap(behind.get).map(_.aggregatesBehind.toLong).sum)
    }
  }

  private def routeToPublisher(aggregateType: AggregateType, message: Any): Unit = publishers.get(aggregateType) match {
    case Some(publisher) => publisher ! message
    case None => log.warning("No command bus registered for " + aggregateType.typeName + ", cannot re-publish: " + message)
  }

  private def publish(publisher: ActorRef, aggregateType: AggregateType, aggregateId: AggregateId, events: Seq[EventInfo[Any]],
                      aggregateRoot: Option[Any], onlyTo: Option[ActorRef], startsAtSquash: Boolean, sizes: Seq[Int]): Unit = {
    val now = System.nanoTime()
    val targets = subscriptions.getOrElse(aggregateType, Vector.empty).filter(s => onlyTo.forall(_ == s.subscriber))
    val (live, ofStopped) = targets.partition(s => !stopped.contains(s.subscriber))
    // F93, F126: the events' stored sizes count in the windows; a size the store did not report counts as 1 KB.
    val bytesOf: Map[Int, Long] = events.indices.map(i => events(i).version.asInt -> (if (i < sizes.size && sizes(i) > 0) sizes(i).toLong else 1024L)).toMap
    def bytes(of: Seq[EventInfo[Any]]): Long = of.map(e => bytesOf(e.version.asInt)).sum

    // A new event goes to every subscription; an event that still waits goes again only to the subscriptions it waits
    // for, sent or held. A re-publication to one subscriber sends it everything it asked for. What only such a
    // re-publication left waiting (no publisher) a full one adopts, as a new event (F264). A subscriber that leaves takes
    // only what waits for it already (F406).
    def wanted(s: SubscribeRequest, event: EventInfo[Any]): Boolean = onlyTo.isDefined || {
      val delivery = deliveries.get(EventKey(aggregateId, event.version))
      delivery.exists(_.waitsFor(_ == Target(s.subscriber, s.kind))) || !leaving.contains(s.subscriber) && delivery.forall(_.publisher.isEmpty)
    }
    val forEach = live.map(s => s -> events.filter(e => wanted(s, e))).filter(_._2.nonEmpty)

    // F222: a message to a subscriber on another node carries its own copy of the state, which its window counts too;
    // on this node the messages share one. F365: a state too large for a message is not sent, but read there.
    val measured = new Measured(aggregateRoot, events.indices.collect { case i if i < sizes.size && sizes(i) > 0 => events(i).version.asInt -> sizes(i) }.toMap)
    def byReference(s: SubscribeRequest): Boolean = s.kind != EventsDelivery && messageSize.onAnotherNode(s.subscriber) &&
      measured.state > (if (s.kind == AggregatesDelivery) messageSize.limit else messageSize.partBudget)
    def stateBytes(s: SubscribeRequest): Long =
      if (s.kind == EventsDelivery || aggregateRoot.isEmpty || !messageSize.onAnotherNode(s.subscriber)) 0L
      else if (byReference(s)) 1024L
      else measured.state

    // F93: a subscriber takes a live publication while it fits its window, its messages of every kind together; for one
    // whose window is full, it is held. A re-publication to one subscriber (a pull, or a gap it asked for) goes as it is.
    val admitted = forEach.groupBy(_._1.subscriber).map { case (subscriber, wanting) =>
      subscriber -> (onlyTo.isDefined || flow.admits(subscriber, aggregateId, wanting.map(_._2.size).sum, wanting.map(w => bytes(w._2) + stateBytes(w._1)).sum))
    }
    val (sends, holds) = forEach.partition { case (s, _) => admitted(s.subscriber) }
    holds.groupBy(_._1.subscriber).foreach { case (subscriber, held) =>
      val heldEvents = held.flatMap(_._2).distinctBy(_.version.asInt)
      flow.hold(subscriber, aggregateType, aggregateId, heldEvents.map(_.version.asInt).min, heldEvents.map(_.version.asInt).max, bytes(heldEvents), now)
    }
    val sentTo = sends.map { case (s, _) => Target(s.subscriber, s.kind) }.toSet
    val heldFor = holds.map { case (s, _) => Target(s.subscriber, s.kind) }.toSet
    // F406: a subscriber that leaves is sent no event new to this bus, though perhaps an earlier one of this publication.
    def takingNew(targets: Set[Target]): Set[Target] =
      if (leaving.isEmpty || onlyTo.isDefined) targets else targets.filterNot(t => leaving.contains(t.subscriber))
    val (newSentTo, newHeldFor) = (takingNew(sentTo), takingNew(heldFor))

    // F188: while a registered subscriber has not answered, no event is complete; its aggregate is re-published once all did.
    if (unanswered.nonEmpty && onlyTo.isEmpty) republishLater(aggregateType, aggregateId)
    var finished = Vector[(Delivery, EventKey)]()
    events.foreach { event =>
      val key = EventKey(aggregateId, event.version)
      deliveries.get(key) match {
        case None =>
          // An event not waiting yet goes to every live subscription, sent or held. A stopped subscriber takes nothing,
          // so its events stay in the outbox until it is back after a restart.
          val delivery = Delivery(aggregateType, if (onlyTo.isEmpty) Some(publisher) else None, now, now, newSentTo, newHeldFor,
            incomplete = ofStopped.nonEmpty || unanswered.nonEmpty, stallLogged = false, permanentDelete = event.event.isInstanceOf[PermanentDeleteEvent[_]])
          if (delivery.done) finished :+= (delivery -> key) else deliveries.put(key, delivery)
        case Some(waiting) if onlyTo.isEmpty && waiting.publisher.isEmpty =>
          // F264: its owner hears of it when every subscription has it, as of a new event.
          deliveries.put(key, waiting.copy(publisher = Some(publisher), firstSent = now, lastSent = now,
            awaiting = waiting.awaiting ++ newSentTo ++ waiting.held.intersect(sentTo), held = waiting.held -- sentTo ++ newHeldFor, incomplete = waiting.incomplete || ofStopped.nonEmpty || unanswered.nonEmpty, stallLogged = false))
        case Some(waiting) =>
          // What was held for a subscriber that takes it now (a pull's part) is sent: it may stall from now on, not from
          // when it was held.
          val nowSent = waiting.held.intersect(sentTo)
          if (nowSent.nonEmpty) {
            deliveries.put(key, waiting.copy(awaiting = waiting.awaiting ++ nowSent, held = waiting.held -- nowSent, lastSent = now, stallLogged = false))
          }
      }
    }

    // A subscription that is sent a later part of the events than the first does not start at the squash event.
    sends.foreach { case (s, forSubscription) =>
      val startsHere = startsAtSquash && forSubscription.head.version == events.head.version
      // F128: a message holds consecutive versions only. What a subscription is sent of a re-publication can have holes
      // (versions whose deliveries do not wait for it, as it subscribed after them), and a subscriber applies a message
      // from its first version to its last: it would step over a hole. Apart, the hole is a gap it asks for.
      val referred = byReference(s)
      consecutive(forSubscription).flatMap(run => if (referred) Seq(run) else partsFor(s, run, measured)).zipWithIndex.foreach { case (part, i) =>
        val message = messageFor(s, aggregateType, aggregateId, part, aggregateRoot, startsHere && i == 0)
        s.subscriber ! DeliveryByReference.of(message).filter(_ => referred).fold(message) { reference =>
          ReactiveMetrics(context.system).metrics.count("reactivecqrs.message.by.reference", Map("class" -> message.getClass.getName), 1L)
          reference
        }
        flow.sent(s.subscriber, SentKey(aggregateId, part.head.version.asInt, s.kind), part.size, bytes(part) + stateBytes(s), now)
      }
    }
    onlyTo.foreach(subscriber => flow.republished(subscriber, aggregateId, events.last.version.asInt))
    eventsLogger.filter(_.isDebugEnabled).foreach(_.debug("EventBus publishing " + aggregateId.asLong + ": " + events.map(_.version.asInt).mkString(",") +
      " to " + sends.map(s => logName(s._1.subscriber)).mkString(", ") + (if (holds.isEmpty) "" else "; held for " + holds.map(h => logName(h._1.subscriber)).mkString(", "))))

    completeAll(finished)
  }

  // F93: once a subscriber's window has room, the owners of what is held for it re-publish it to it, oldest first.
  private def pull(subscriber: ActorRef): Unit =
    flow.pulls(subscriber, options.pullPartEvents, options.pullPartBytes, System.nanoTime()).foreach { p =>
      routeToPublisher(p.aggregateType, RepublishRange(p.aggregateId, AggregateVersion(p.from), subscriber))
    }

  private def consecutive(events: Seq[EventInfo[Any]]): Seq[Seq[EventInfo[Any]]] =
    events.foldLeft(Vector[Vector[EventInfo[Any]]]()) { (runs, event) =>
      if (runs.nonEmpty && runs.last.last.version.asInt + 1 == event.version.asInt) runs.init :+ (runs.last :+ event) else runs :+ Vector(event)
    }

  /** The sizes of one publication's events, by their `stored` sizes, and of its state, for subscribers on another node.
    * F331: estimated, not serialized, as this actor's only thread sends every delivery of the node, and the state no
    * further than the limit; the cluster serializer sends by reference what is over the limit after all (F365). */
  private final class Measured(aggregateRoot: Option[Any], stored: Map[Int, Int]) {
    def event(e: EventInfo[Any]): Long = 128L + stored.get(e.version.asInt).fold(SizeEstimate.likely(e.event, messageSize.limit))(_.toLong)
    lazy val state: Long = aggregateRoot.fold(0L)(SizeEstimate.likely(_, messageSize.limit))
  }

  // F121: a subscriber on another node takes several events in parts whose events, and the state that comes with them,
  // stay within half of what a message between nodes may carry. One event goes as it is: if even that is too large, the
  // cluster serializer sends a reference to it instead (F365).
  private def partsFor(s: SubscribeRequest, events: Seq[EventInfo[Any]], measured: Measured): Seq[Seq[EventInfo[Any]]] =
    if (events.size < 2 || s.kind == AggregatesDelivery || !messageSize.onAnotherNode(s.subscriber)) Seq(events)
    else {
      val budget = messageSize.partBudget - (if (s.kind == AggregatesWithEventsDelivery) measured.state else 0)
      val parts = Vector.newBuilder[Seq[EventInfo[Any]]]
      var part = Vector[EventInfo[Any]]()
      var used = 0L
      events.foreach { event =>
        val size = measured.event(event)
        if (part.nonEmpty && used + size > budget) {
          parts += part
          part = Vector()
          used = 0
        }
        part :+= event
        used += size
      }
      (parts += part).result()
    }

  private def messageFor(s: SubscribeRequest, aggregateType: AggregateType, aggregateId: AggregateId, events: Seq[EventInfo[Any]],
                         aggregateRoot: Option[Any], startsAtSquash: Boolean): AnyRef = s match {
    case _: SubscribeForEvents => IdentifiableEvents(aggregateType, aggregateId, events, startsAtSquash)
    case _: SubscribeForAggregates => AggregateWithType(aggregateType, aggregateId, events.last.version, events.map(_.version), aggregateRoot, startsAtSquash,
      oldestAt = Some(events.head.timestamp))
    case _: SubscribeForAggregatesWithEvents => AggregateWithTypeAndEvents(aggregateType, aggregateId, aggregateRoot, events, startsAtSquash)
  }

  private def finish(target: Target, aggregateId: AggregateId, versions: Seq[AggregateVersion], failed: Option[String]): Unit = {
    // F191: once while a subscription of an aggregate fails, as every later delivery of it is answered with the same failure.
    if (failed.isEmpty) failureLogged -= (target -> aggregateId)
    else if (!failureLogged.contains(target -> aggregateId)) {
      failureLogged += target -> aggregateId
      if (failureLogged.size > MaxFailuresRemembered) failureLogged -= failureLogged.head
      failed.foreach(error => log.warning("Subscriber " + logName(target.subscriber) + " failed on aggregate " + aggregateId.asLong +
        " versions " + versions.map(_.asInt).mkString(",") + ": " + error))
    }
    ended(target, aggregateId, versions, incomplete = false)
  }

  private def ended(target: Target, aggregateId: AggregateId, versions: Seq[AggregateVersion], incomplete: Boolean): Unit = {
    versions.headOption.foreach(first => flow.answered(target.subscriber, SentKey(aggregateId, first.asInt, target.kind)))
    narrow(versions.map(EventKey(aggregateId, _)).flatMap(key => deliveries.get(key).map(key -> _)), _ == target, incomplete)
    pull(target.subscriber)
    if (leaving.contains(target.subscriber)) leaveIfAnswered(target.subscriber)
  }

  // F406: every update of what it was sent is on its way by then, as it answers after it committed.
  private def leaveIfAnswered(subscriber: ActorRef): Unit = if (flow.idle(subscriber)) leave(subscriber)

  private def leave(subscriber: ActorRef): Unit = leaving.get(subscriber).foreach { asker =>
    removeSubscriber(subscriber, keepOutbox = false)
    asker ! SubscriberRemoved(subscriber)
  }

  // Acknowledges the owners of the completed deliveries, grouped by owner and aggregate; incomplete ones keep their
  // outbox rows.
  private def completeAll(finished: Seq[(Delivery, EventKey)]): Unit =
    finished.collect { case (delivery, key) if delivery.publisher.isDefined && !delivery.incomplete => (delivery.publisher.get, delivery, key) }
      .groupBy { case (publisher, _, key) => (publisher, key.aggregateId) }
      .foreach { case ((publisher, aggregateId), acked) =>
        publisher ! PublishEventsAck(aggregateId, acked.map(_._3.version).sortBy(_.asInt),
          acked.collectFirst { case (_, delivery, key) if delivery.permanentDelete => key.version })
      }

  // A subscriber that stops takes no more deliveries: its waiting ones end without an ack, held ones too, and so do
  // later ones of its aggregate types, so their outbox rows stay for the next start while the other subscribers keep
  // flowing (D20b). It is an error only when nothing replaces it before the next start (F176): it stopped neither as its
  // node shuts down (a singleton does so as its node leaves) nor while a registered subscriber is asked for its replacement.
  private def subscriberStopped(subscriber: ActorRef, askedAgain: Iterable[ActorRef]): Unit = {
    if (!stopped.contains(subscriber)) {
      if (nodeShutsDown)
        log.info("Subscriber " + subscriber.path + " stopped as the node shuts down; its events stay in the outbox")
      else if (askedAgain.nonEmpty)
        log.info("Subscriber " + subscriber.path + " stopped; its events stay in the outbox until " +
          askedAgain.map(logName).mkString(", ") + " answers with its replacement")
      else log.error("Subscriber " + subscriber.path + " stopped; its events stay in the outbox until the next start")
      stopped += subscriber
      flow.remove(subscriber)
      narrow(deliveries.entriesWhere(_.waitsFor(_.subscriber == subscriber)), _.subscriber == subscriber, incomplete = true)
    }
  }

  // F182: a node that is downed ends its cluster first, which stops the singletons' proxies, and starts its coordinated
  // shutdown a moment later.
  private def nodeShutsDown: Boolean = CoordinatedShutdown(context.system).shutdownReason().isDefined ||
    Singletons.isCluster(context.system) && Cluster(context.system).isTerminated

  // A removed subscriber takes nothing more, and no delivery waits for it any more: one it was the last to answer is
  // complete, so its owner is acknowledged (unlike a stopped subscriber's, which keeps its outbox rows), unless the
  // outbox is kept for its replacement: then its deliveries end as a stopped subscriber's do.
  private def removeSubscriber(subscriber: ActorRef, keepOutbox: Boolean): Unit = {
    context.unwatch(subscriber)
    subscriptions = subscriptions.map { case (aggregateType, requests) => aggregateType -> requests.filterNot(_.subscriber == subscriber) }.filter(_._2.nonEmpty)
    answeredWith = answeredWith.map { case (r, subscribers) => r -> (subscribers - subscriber) }
    stopped -= subscriber
    leaving -= subscriber
    flow.remove(subscriber)
    noLongerUnanswered(subscriber)
    narrow(deliveries.entriesWhere(_.waitsFor(_.subscriber == subscriber)), _.subscriber == subscriber, incomplete = keepOutbox)
  }


  private def checkDeadlines(): Unit = {
    val now = System.nanoTime()
    val deadline = options.deadline.toNanos
    val expired = deliveries.firstSentBy(now - deadline)
    if (expired.nonEmpty) {
      val ended = expired.flatMap { case (key, delivery) => (delivery.awaiting ++ delivery.held).toSeq.map(target => (key, delivery, target)) }
      ended.take(options.stallLinesPerTick).foreach { case (key, delivery, target) =>
        log.error((if (delivery.held.contains(target)) "Held for a full window" else "Undelivered") + " after " + options.deadline + ": " +
          delivery.aggregateType.simpleName + " " + key.aggregateId.asLong + " version " + key.version.asInt + " to " + logName(target.subscriber) +
          " (" + target.kind + "); it stays in the outbox until it is published again")
      }
      if (ended.size > options.stallLinesPerTick) {
        log.error(s"${ended.size - options.stallLinesPerTick} more deliveries ended undelivered after ${options.deadline}")
      }
      ended.foreach { case (key, delivery, target) =>
        undelivered.enqueue(Undelivered(delivery.aggregateType, key.aggregateId, key.version, nameOf(target.subscriber), target.kind, Instant.now))
      }
      while (undelivered.size > undeliveredKept) undelivered.dequeue()
      narrow(expired, _ => true, incomplete = true)
    }

    // One line per stalled delivery, at most a few per tick: under overload the summary says the rest. A delivery held
    // for a full window is not stalled: it waits for its pull (F93), and the summary counts it.
    val stallAfter = options.stallAfter.toNanos
    deliveries.lastSentBy(now - stallAfter).zipWithIndex.foreach { case ((key, delivery), index) =>
        if (index < options.stallLinesPerTick) {
          log.warning("Delivery waits for " + options.stallAfter + ": " + delivery.aggregateType.simpleName + " " + key.aggregateId.asLong +
            " version " + key.version.asInt + " to " + delivery.awaiting.map(t => logName(t.subscriber) + " (" + t.kind + ")").mkString(", "))
        }
        deliveries.put(key, delivery.copy(stallLogged = true))
      }
    if (now - lastSummary >= options.summaryInterval.toNanos) {
      lastSummary = now
      val stalled = deliveries.values.filter(d => d.awaiting.nonEmpty && now - d.lastSent >= stallAfter).toSeq
      if (stalled.nonEmpty) {
        log.warning(s"${stalled.size} deliveries wait longer than ${options.stallAfter}, by subscriber: " +
          stalled.flatMap(_.awaiting).groupBy(t => logName(t.subscriber)).map { case (name, waits) => name + " " + waits.size }.mkString(", "))
      }
      val behind = flow.status.filter(_._2.aggregatesBehind > 0)
      if (behind.nonEmpty) {
        log.warning("Subscribers with events held beyond their window (F93), as events in flight / bytes in flight / aggregates held: " +
          behind.map { case (s, f) => logName(s) + " " + f.events + " / " + f.bytes + " / " + f.aggregatesBehind }.mkString(", "))
      }
    }
  }

  // These deliveries no longer wait for the targets `target` selects, `incomplete` when those did not answer (their outbox
  // rows stay); those done are completed.
  private def narrow(entries: Seq[(EventKey, Delivery)], target: Target => Boolean, incomplete: Boolean): Unit = {
    var finished = Vector[(Delivery, EventKey)]()
    entries.foreach { case (key, delivery) =>
      val rest = delivery.without(target).copy(incomplete = delivery.incomplete || incomplete)
      if (rest.done) {
        deliveries.remove(key)
        finished :+= (rest -> key)
      } else {
        deliveries.put(key, rest)
      }
    }
    completeAll(finished)
  }

  private def status: DeliveryStatus = DeliveryStatus(deliveries.size, undelivered.toList, stopped.toSeq.map(nameOf).distinct.sorted,
    deliveries.heldSize, flow.status.toSeq.collect { case (s, f) if f.aggregatesBehind > 0 => nameOf(s) -> f.aggregatesBehind }.groupMapReduce(_._1)(_._2)(_ + _))
}
