package io.reactivecqrs.core.rebuild

/** What the supervisors of the managed projections are sent by their own helpers, which only this package can make. */
object RebuildMessages {
  val slotGranted: Any = ProjectionSupervisor.BuildSlotGranted
}
