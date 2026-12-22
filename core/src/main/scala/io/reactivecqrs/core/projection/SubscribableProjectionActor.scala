package io.reactivecqrs.core.projection

import java.time.{Duration, Instant}
import java.util.concurrent.ConcurrentHashMap

import org.apache.pekko.actor.{ActorRef, Cancellable, Terminated}
import io.reactivecqrs.core.projection.SubscribableProjectionActor._

import scala.collection.mutable
import scala.concurrent.duration.{DurationDouble, FiniteDuration}
import scala.util.{Failure, Success, Try}
import scala.reflect.runtime.universe._

/** The messages of a projection that pushes its updates to subscribers (chapter 11). */
object SubscribableProjectionActor {

  /** How long a subscription lives without a renewal, in milliseconds: 10 minutes. */
  val defaultSubscriptionTTL = 600000

  /** F216: the most subscriptions a projection keeps, and the most updates its cache keeps. */
  val MaxSubscriptions = 100000
  val MaxCachedUpdates = 10000
  /** F406: the most updates a new build keeps for the subscribers of the one it replaces while that one stops; at that
    * many it waits no longer (F407). */
  val MaxHeldUpdates = 10000

  /** To a subscriber: its subscription is registered under `subscriptionId`. */
  case class SubscribedForProjectionUpdates(subscriptionId: String)

  /** Ends these subscriptions; answered `ProjectionSubscriptionsCancelled` with those it ended or did not know. Only a
    * subscription's own listener ends it (F241). */
  case class CancelProjectionSubscriptions(subscriptions: List[String])

  /** Keeps a subscription alive for another `subscriptionTTL`; from anyone but its listener, answered as cancelled (F241). */
  case class RenewSubscription(subscriptionId: String)

  /** To a subscriber: these subscriptions ended (cancelled, their id was taken by another subscriber, there are too many,
    * or updates of them may be lost, F407): one that still wants its updates subscribes again and reads anew what it
    * shows. */
  case class ProjectionSubscriptionsCancelled(subscriptions: List[String])

  /** To a subscriber: an update its filter let through, as the filter made it. */
  case class SubscriptionUpdated[UPDATE](subscriptionId: String, data: UPDATE)

  /** The projection's own tick (every minute): ends the subscriptions idle for longer than `subscriptionTTL` and trims
    * the updates cache. */
  case object ClearIdleSubscriptions

  /** From a retired build to its successor (D57): the push subscriptions it held, which the successor keeps serving.
    * Their filters move with them, so a filter must not use the old build's stores. */
  case class SubscriptionsHandedOver(subscriptions: Seq[SubscriptionInfo])

  private case class SendUpdate(update: Any, typeName: String)

  // F406, between the instances of two builds at a switch.
  /** To the instance replaced: `listener`'s subscription ended in its successor: it pushes for it no longer. */
  private case class EndedInSuccessor(subscriptionId: String, listener: ActorRef)
  /** To the instance replaced: `listener` took `subscriptionId` in its successor, which pushes for it. */
  private case class TakenInSuccessor(subscriptionId: String, listener: ActorRef)
  /** To the successor, from the instance replaced as it retires: it has pushed all it had. */
  private case object PushedAll
  /** To the successor of one that was replaced itself: updates of these subscriptions may be lost (F407). */
  private case class UpdatesMissed(subscriptionIds: Set[String])

  /** F407: what each push of an instance goes through. Its successor closes it, so that from then on the instance pushes
    * nothing, also when it is held up and reads no message, and what the successor pushes comes after all of it: the
    * instances of two builds are always in one JVM, as their supervisor's children. */
  private class PushGate {
    private var open = true
    def push(send: => Unit): Unit = synchronized(if (open) send)
    def close(): Unit = synchronized { open = false }
  }
  private val gates = new ConcurrentHashMap[ActorRef, PushGate]() // of the instances that run

  /** What an instance does for the subscriptions of the one it replaces until that one stops: `held` are the updates it
    * has for them, `handed` their ids (none before they came: what it applies until then its predecessor gets as well). */
  private class Handover(val predecessor: ActorRef, val end: Cancellable) {
    var received = false
    val handed = mutable.HashSet[String]()
    val held = mutable.ArrayBuffer[SendUpdate]()
    // Asked of this instance before the subscriptions came: ids with who asked; at most `maxSubscriptions` each (F409).
    var cancelled = Set[(String, ActorRef)]()
    var renewed = Set[(String, ActorRef)]()
  }
}

/** An update kept in the updates cache, with when it arrived. */
case class UpdateCacheEntry(arrived: Instant, value: Any, typeName: String = "")

/** A push subscription: who gets the updates of the type `typeName` that `acceptor` lets through, renewed last at
  * `renewal`. */
case class SubscriptionInfo(subscriptionId: String, listener: ActorRef, acceptor: _ => Option[_], typeName: String, renewal: Instant)

/**
  * A projection that pushes what its listeners send (`sendUpdate`) to the subscribers whose filters take it, after the
  * listener's transaction commits (F161).
  *
  * @param updatesCacheTTL how long updates are kept, so that a new subscription gets those it missed
  *                        (`missedUpdatesFilter`); `Duration.ZERO` keeps none
  * @param subscriptionTTL how long a subscription lives without a `RenewSubscription`, in milliseconds
  *
  * F216: at most `MaxSubscriptions` subscriptions (one beyond is answered `ProjectionSubscriptionsCancelled` at once) and
  * `MaxCachedUpdates` cached updates; a subscriber that stops loses its subscriptions at once; a cancel or an expiry costs
  * the same however many there are. Each update still runs every filter of its type.
  */
abstract class SubscribableProjectionActor(updatesCacheTTL: Duration = Duration.ZERO, subscriptionTTL: Int = SubscribableProjectionActor.defaultSubscriptionTTL, options: ProjectionActorOptions = ProjectionActorOptions.DEFAULT) extends ProjectionActor(options) {

  /** The projection's own subscription messages: each calls `handleSubscribe` with its filter. */
  protected def receiveSubscriptionRequest: Receive

  /** `receiveSubscriptionRequest` and the library's subscription messages. */
  protected def receiveSubscription: Receive = receiveSubscriptionRequest orElse {
    case CancelProjectionSubscriptions(subscriptionsToCancel) =>
      // F241: another's subscription is left as it is: a sender that learnt an id cannot end its updates.
      val (others, own) = subscriptionsToCancel.partition(id => subscriptions.get(id).exists(_.listener != sender()))
      if (others.nonEmpty) log.warning("Projection " + projectionName + ": " + sender() + " may not cancel subscriptions of another listener: " + others.mkString(", "))
      own.foreach(handleUnsubscribe)
      own.foreach(endInPredecessor(_, sender()))
      handover.filter(_.cancelled.size > maxSubscriptions).foreach(takeOverNow(_, "too many cancellations wait for its subscriptions"))
      sender() ! ProjectionSubscriptionsCancelled(own)
    case RenewSubscription(subscriptionId) => renewSubscription(subscriptionId)
    case ClearIdleSubscriptions => clearIdleSubscriptions()
    case update: SendUpdate => handover match {
      case None => deliverUpdate(update.update, update.typeName)
      case Some(h) => deliverDuringHandover(h, update)
    }
    case SubscriptionsHandedOver(handed) => takeOver(handed)
    case EndedInSuccessor(id, listener) =>
      if (subscriptions.get(id).exists(_.listener == listener)) handleUnsubscribe(id)
      endInPredecessor(id, listener)
    case TakenInSuccessor(id, listener) =>
      // F408: once handed over, the successor tells the one that had it.
      if (replacedBy.isEmpty) subscriptions.get(id).filter(_.listener != listener).foreach(cancelled)
      handleUnsubscribe(id)
      handover.foreach(_.predecessor ! TakenInSuccessor(id, listener))
    case PushedAll => handover.filter(_.predecessor == sender()).foreach(endHandover)
    case UpdatesMissed(ids) => handover.filter(_.predecessor == sender()).foreach { h =>
      val missed = ids.filter(h.handed.contains) // one made here since missed nothing
      h.handed --= missed
      toldToReload(missed)
    }
    case Terminated(predecessor) if handover.exists(_.predecessor == predecessor) => handover.foreach(takeOverNow(_, "it stopped before it had pushed all"))
    case Terminated(listener) if byListener.contains(listener) => byListener.get(listener).toList.flatten.foreach(handleUnsubscribe)
  }

  override protected def onRetired(successor: Option[ActorRef]): Unit = {
    handover.foreach(takeOverNow(_, "the one that replaced it retires first"))
    if (replacedBy.isEmpty) successor.foreach(onReplacedBy)
    replacedBy.foreach(_ ! PushedAll)
  }

  // ************** The switch to a new build (F406)

  private var handover: Option[Handover] = None // while the instance this one replaces still runs
  private var replacedBy: Option[ActorRef] = None // which has its subscriptions; it pushes for them until it stops
  private var takenOverFrom: Option[ActorRef] = None // the one this instance waited no longer for: it pushes nothing any more
  private val gate = gates.computeIfAbsent(self, _ => new PushGate)

  private[projection] override def onReplacedBy(successor: ActorRef): Unit = {
    replacedBy = Some(successor)
    successor ! SubscriptionsHandedOver(subscriptions.values.toVector)
  }

  private[projection] override def onReplacing(predecessor: ActorRef, within: FiniteDuration): Unit = {
    context.watch(predecessor)
    handover = Some(new Handover(predecessor, context.system.scheduler.scheduleOnce(within, self, HandoverEnds(predecessor))(context.dispatcher)))
  }

  private[projection] override def onHandoverEnds(predecessor: ActorRef): Unit =
    handover.filter(_.predecessor == predecessor).foreach(takeOverNow(_, "it did not finish in time"))

  // One this instance has already was taken again here, under the same id: the newer one stays.
  private def takeOver(handed: Seq[SubscriptionInfo]): Unit = {
    val (taken, fresh) = handed.partition(s => subscriptions.contains(s.subscriptionId))
    taken.filter(s => subscriptions(s.subscriptionId).listener != s.listener).foreach(cancelled)
    // F407: handed over after this one stopped waiting for it: what was applied meanwhile was pushed to none of them.
    if (takenOverFrom.contains(sender())) fresh.foreach(cancelled)
    else {
      val now = Instant.now()
      def asked(ids: Handover => Set[(String, ActorRef)], s: SubscriptionInfo): Boolean = handover.exists(ids(_).contains(s.subscriptionId -> s.listener))
      val wanted = fresh.filterNot(asked(_.cancelled, _)).map(s => if (asked(_.renewed, s)) s.copy(renewal = now) else s)
      val added = admitted(wanted)
      added.foreach(add)
      handover.foreach { h =>
        h.handed ++= added.iterator.map(_.subscriptionId)
        h.received = true
        answerRenewals(h)
      }
      replacedBy.foreach(_ ! SubscriptionsHandedOver(added)) // replaced itself before they came
    }
  }

  // F409: as many as there is room for, those renewed last first; the others are told, and the one replaced pushes for
  // them no more.
  private def admitted(wanted: Seq[SubscriptionInfo]): Seq[SubscriptionInfo] = {
    val room = math.max(maxSubscriptions - subscriptions.size, 0)
    if (wanted.size <= room) wanted else {
      val (kept, refused) = wanted.sortBy(_.renewal)(Ordering[Instant].reverse).splitAt(room)
      log.warning("Projection " + projectionName + " holds " + maxSubscriptions + " subscriptions; " + refused.size + " of the replaced build are refused")
      refused.foreach { s =>
        handover.foreach(_.predecessor ! EndedInSuccessor(s.subscriptionId, s.listener))
        cancelled(s)
      }
      kept
    }
  }

  private def cancelled(s: SubscriptionInfo): Unit = s.listener ! ProjectionSubscriptionsCancelled(List(s.subscriptionId))

  // Its listener ended it: the one replaced pushes for it no more, nor hands it over.
  private def endInPredecessor(subscriptionId: String, listener: ActorRef): Unit = handover.foreach { h =>
    if (!h.received) {
      h.cancelled += subscriptionId -> listener
      h.renewed -= subscriptionId -> listener
    }
    h.predecessor ! EndedInSuccessor(subscriptionId, listener)
  }

  // F408: who renewed one that did not come, or is another's, subscribes again (F133).
  private def answerRenewals(h: Handover): Unit = {
    h.renewed.filterNot { case (id, listener) => subscriptions.get(id).exists(_.listener == listener) }
      .foreach { case (id, listener) => listener ! ProjectionSubscriptionsCancelled(List(id)) }
    h.renewed = Set.empty
    h.cancelled = Set.empty
  }

  // The subscriptions made here get it now. It waits for the others only while there is one of its type.
  private def deliverDuringHandover(h: Handover, update: SendUpdate): Unit = {
    deliverUpdate(update.update, update.typeName, id => !h.handed.contains(id))
    if (h.handed.nonEmpty && subscriptionsPerType.get(update.typeName).exists(_.exists(h.handed.contains))) h.held += update
    if (h.held.size >= MaxHeldUpdates) takeOverNow(h, "too many updates wait for it")
  }

  // The one replaced has pushed all it had: what waited for that comes after it.
  private def endHandover(h: Handover): Unit = {
    handover = None
    h.end.cancel()
    context.unwatch(h.predecessor)
    h.held.foreach(update => pushUpdate(update.update, update.typeName, h.handed.contains))
    answerRenewals(h)
  }

  // F407: it waits no longer for the one replaced, which pushes nothing from now on. That one may have had updates that
  // this one applied before the switch, so nobody can tell what its subscribers miss: they are told to subscribe again.
  private def takeOverNow(h: Handover, why: String): Unit = {
    Option(gates.get(h.predecessor)).foreach(_.close())
    takenOverFrom = Some(h.predecessor)
    log.warning("Projection " + projectionName + " waits no longer for the replaced build to push its last updates (" + why + "): " + h.held.size +
      " that waited are pushed, and its " + h.handed.size + " subscribers are told to subscribe again, as they may miss some")
    endHandover(h)
    toldToReload(h.handed.toSet)
  }

  // Of one replaced itself, its successor has them, and tells them once this one has pushed all.
  private def toldToReload(ids: Set[String]): Unit = if (ids.nonEmpty) {
    if (replacedBy.isEmpty) ids.flatMap(subscriptions.get).groupBy(_.listener).foreach { case (listener, ended) =>
      listener ! ProjectionSubscriptionsCancelled(ended.map(_.subscriptionId).toList)
    } else replacedBy.foreach(_ ! UpdatesMissed(ids))
    ids.foreach(handleUnsubscribe)
  }

  override protected def receiveUpdate = super.receiveUpdate orElse receiveSubscription

  private[projection] def maxSubscriptions: Int = MaxSubscriptions // for tests

  private val subscriptions = mutable.HashMap[String, SubscriptionInfo]()
  private val subscriptionsPerType = mutable.HashMap[String, mutable.LinkedHashSet[String]]()
  private val byListener = mutable.HashMap[ActorRef, Set[String]]() // watched, so a stopped one's go (F216)
  private val updatesCache: mutable.Queue[UpdateCacheEntry] = mutable.Queue.empty

  // Expires idle subscriptions and trims the updates cache; created with each instance and cancelled when it stops (F95).
  private val ticks = context.system.scheduler.scheduleWithFixedDelay(1.minute, 1.minute, self, ClearIdleSubscriptions)(context.dispatcher)

  override def postStop(): Unit = {
    ticks.cancel()
    handover.foreach(_.end.cancel())
    gates.remove(self)
    super.postStop()
  }

  override def postRestart(reason: Throwable): Unit = {
    // do not call preStart
  }

  /** Registers `listener` for the updates of type `DATA` that `filter` turns into an `UPDATE`, under `subscriptionId`
    * (an id used again replaces its subscription), answers `SubscribedForProjectionUpdates`, and sends the cached
    * updates that `missedUpdatesFilter` picks. */
  protected def handleSubscribe[DATA: TypeTag, UPDATE](subscriptionId: String, listener: ActorRef,
                                                                 filter: DATA => Option[UPDATE],
                                                                 missedUpdatesFilter: DATA => Boolean = (d: DATA) => false): Unit = {
    try {
      val typeName = typeTag[DATA].toString()

      // F161: an id used again replaces its subscription; a listener it took the id from is told it is cancelled.
      subscriptions.get(subscriptionId).filter(_.listener != listener)
        .foreach(replaced => replaced.listener ! ProjectionSubscriptionsCancelled(List(subscriptionId)))
      if (subscriptions.size >= maxSubscriptions && !subscriptions.contains(subscriptionId)) {
        log.warning("Projection " + projectionName + " holds " + maxSubscriptions + " subscriptions; " + subscriptionId + " is refused")
        listener ! ProjectionSubscriptionsCancelled(List(subscriptionId))
        return
      }
      add(SubscriptionInfo(subscriptionId, listener, filter, typeName, Instant.now()))
      handover.foreach { h =>
        h.handed -= subscriptionId
        h.predecessor ! TakenInSuccessor(subscriptionId, listener)
      }

      listener ! SubscribedForProjectionUpdates(subscriptionId)

      if (updatesCacheTTL != Duration.ZERO) {
        val shouldArriveAfter = Instant.now().minus(updatesCacheTTL)
        // F267: only the subscription's type's updates, each on its own: a filter that throws keeps no other from it.
        updatesCache.filter(d => d.typeName == typeName && d.arrived.isAfter(shouldArriveAfter)).foreach { d =>
          Try(Some(d.value.asInstanceOf[DATA]).filter(missedUpdatesFilter).flatMap(filter)) match {
            case Success(update) => update.foreach(u => listener ! SubscriptionUpdated(subscriptionId, u))
            case Failure(e) => log.error(e, "Projection " + projectionName + ": the filter of subscription " + subscriptionId + " failed on a missed update")
          }
        }
      }

      if (log.isDebugEnabled) {
        log.debug("New subscription for " + listener.path.toStringWithoutAddress + " on " + typeName + ", id: " + subscriptionId + ", subscriptions count: " + subscriptions.size)
      }
    } catch {
      case e: Exception => log.error(e, "Exception while handling subscription") //log only because projection update is more important than subscription
    }
  }

  private def add(subscription: SubscriptionInfo): Unit = {
    handleUnsubscribe(subscription.subscriptionId)
    subscriptions += subscription.subscriptionId -> subscription
    subscriptionsPerType.getOrElseUpdate(subscription.typeName, mutable.LinkedHashSet()) += subscription.subscriptionId
    if (!byListener.contains(subscription.listener)) context.watch(subscription.listener)
    byListener(subscription.listener) = byListener.getOrElse(subscription.listener, Set.empty) + subscription.subscriptionId
  }

  // Listeners call this, and in parallel mode they run on pool threads: the update reaches the subscriptions through a
  // message, so the subscription maps are only touched on the actor's thread. F161: it is sent once the listener's
  // transaction has committed, so a batch that rolls back, or is tried again, pushes nothing it did not store.
  /** Pushes `u` to the subscriptions of its type, once the listener's transaction commits. */
  protected def sendUpdate[DATA: TypeTag](u: DATA): Unit = {
    val update = SendUpdate(u, typeTag[DATA].toString())
    afterCommit(self ! update)
  }

  private def trimUpdatesCache(): Unit = {
    val shouldArriveAfter = Instant.now().minus(updatesCacheTTL)
    while (updatesCache.headOption.exists(e => e.arrived.isBefore(shouldArriveAfter)) || updatesCache.size > MaxCachedUpdates) updatesCache.dequeue()
  }

  private def deliverUpdate(u: Any, typeName: String, to: String => Boolean = _ => true): Unit = {
    try {
      if(updatesCacheTTL != Duration.ZERO) {
        updatesCache += UpdateCacheEntry(Instant.now(), u, typeName)
        trimUpdatesCache()
      }
      pushUpdate(u, typeName, to)
    } catch {
      case e: Exception => log.error(e, "Exception while handling subscription update") //log only because projection update is more important than subscription
    }
  }

  private def pushUpdate(u: Any, typeName: String, to: String => Boolean): Unit = {
    try {
      subscriptionsPerType.get(typeName).iterator.flatten.filter(to).flatMap(subscriptions.get).foreach { subscription =>
        // F161: each subscription on its own: a filter that throws keeps the update from no other.
        Try(subscription.acceptor.asInstanceOf[Any => Option[_]](u)) match { // and translate data to message for subscriber
          case Success(result) => result.foreach(r => gate.push(subscription.listener ! SubscriptionUpdated(subscription.subscriptionId, r))) // and send message if not None
          case Failure(e) => log.error(e, "Projection " + projectionName + ": the filter of subscription " + subscription.subscriptionId + " failed on an update")
        }
      }
    } catch {
      case e: Exception => log.error(e, "Exception while handling subscription update") //log only because projection update is more important than subscription
    }
  }

  // F133: a subscription this instance does not know expired, or was held by an instance that stopped (the projection's
  // singleton moved, M5): the renewer is told it is cancelled, so it subscribes again instead of waiting for updates.
  // F241: so is one that is not the subscription's listener, which keeps it from keeping another's subscription alive.
  private def renewSubscription(subscriptionId: String): Unit = {
    subscriptions.get(subscriptionId).filter(_.listener == sender()) match {
      case None if handover.exists(h => !h.received && h.renewed.size < maxSubscriptions) => handover.foreach(_.renewed += subscriptionId -> sender()) // F406: it may be on its way
      case None => sender() ! ProjectionSubscriptionsCancelled(List(subscriptionId))
      case Some(subscription) => subscriptions += subscriptionId -> subscription.copy(renewal = Instant.now())
    }
  }

  private def clearIdleSubscriptions(): Unit = {
    trimUpdatesCache()
    val now = Instant.now()
    // F406: of one replaced, the renewals go to its successor.
    val idle = if (replacedBy.isDefined) Vector.empty else subscriptions.values.filter(_.renewal.plusMillis(subscriptionTTL).isBefore(now)).map(_.subscriptionId).toVector
    idle.foreach(handleUnsubscribe)
    if (idle.nonEmpty && log.isDebugEnabled) log.debug("Invalidated idle subscriptions " + idle + ", remains " + subscriptions.size + " subscriptions")
  }

  private def handleUnsubscribe(subscriptionId: String): Unit = subscriptions.remove(subscriptionId).foreach { subscription =>
    subscriptionsPerType.get(subscription.typeName).foreach { ids =>
      ids -= subscriptionId
      if (ids.isEmpty) subscriptionsPerType -= subscription.typeName
    }
    val left = byListener.getOrElse(subscription.listener, Set.empty) - subscriptionId
    if (left.nonEmpty) byListener(subscription.listener) = left else {
      byListener -= subscription.listener
      context.unwatch(subscription.listener)
    }
    if (log.isDebugEnabled) log.debug("Subscription cancelled for subscription id " + subscriptionId + ", subscriptions count: " + subscriptions.size)
  }
}
