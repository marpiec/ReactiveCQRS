package io.reactivecqrs.core.delivery

import java.util.concurrent.ConcurrentHashMap

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.AggregateId
import io.reactivecqrs.core.aggregate.AggregateRestorer
import io.reactivecqrs.core.eventstore.EventStoreState
import io.reactivecqrs.core.util.Errors
import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem, Extension, ExtensionId, ExtensionIdProvider}

/** What a delivery by reference stands for: the events (none when only the state was asked for) and the state at its last
  * version (`None` when only the events were, or when the aggregate was deleted by then). */
private[core] case class DeliveryContent(events: Seq[EventInfo[Any]], aggregateRoot: Option[Any])

/** Reads the content of deliveries of one aggregate type from the store. */
private[core] class DeliveryContentReader(eventStore: EventStoreState, restorer: AggregateRestorer[_]) {

  /** `None`: the store no longer has these versions (the aggregate was squashed, or deleted, after they were sent). */
  def read(id: AggregateId, from: AggregateVersion, to: AggregateVersion, events: Boolean, state: Boolean): Option[DeliveryContent] = {
    val stored = if (events) Errors.contained(eventStore.readEventsRange[Any](id, from, to)) else Nil
    val complete = !events || stored.map(_.version.asInt) == (from.asInt to to.asInt)
    if (!complete) None
    else if (!state) Some(DeliveryContent(stored, None))
    else try {
      val restored = restorer.restore(id, Some(Left(to)))
      if (restored.version == to) Some(DeliveryContent(stored, Option[Any](restored.root))) else None
    } catch { case _: AggregateSquashedException => None }
  }
}

/**
  * F365: the readers of this node, by aggregate type. A delivery too large for a message between nodes comes to its
  * subscriber by reference, with versions only, and the subscriber reads the rest from the store. A node's command buses
  * and its `Projections` register a reader for each type they have the context of.
  */
private[core] class DeliveryContents extends Extension {
  private val readers = new ConcurrentHashMap[AggregateType, DeliveryContentReader]()

  def register(aggregateType: AggregateType, eventStore: EventStoreState, restorer: AggregateRestorer[_]): Unit =
    readers.put(aggregateType, new DeliveryContentReader(eventStore, restorer))

  /** The reader of `aggregateType`; throws when the node has none. */
  def of(aggregateType: AggregateType): DeliveryContentReader = Option(readers.get(aggregateType)).getOrElse(
    throw new IllegalStateException("The delivery was too large to be sent from its node, and this node has no command bus of " +
      aggregateType.typeName + ", nor its context in ProjectionsSettings.contexts, to read it from the store with (F365)"))
}

private[core] object DeliveryContents extends ExtensionId[DeliveryContents] with ExtensionIdProvider {
  override def createExtension(system: ExtendedActorSystem): DeliveryContents = new DeliveryContents
  override def lookup: DeliveryContents.type = DeliveryContents
  override def get(system: ActorSystem): DeliveryContents = super.get(system)
}
