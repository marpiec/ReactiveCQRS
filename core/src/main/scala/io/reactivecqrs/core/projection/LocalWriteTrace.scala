package io.reactivecqrs.core.projection

/** Optional timing for the local benchmark. All fields belong to one transaction. */
private[reactivecqrs] final class LocalWriteTrace {
  var began, entered, leaving, listener, read, write, events, versions, dueKeys: Long = 0L
  var grouped = false
}
