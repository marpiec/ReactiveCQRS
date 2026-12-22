package io.reactivecqrs.core.projection

/** Opt-in benchmark timestamps. Single-use requests within one JVM only.
  * Each stage writes before forwarding to the next mailbox. */
private[reactivecqrs] trait LocalQueryTrace {
  var forwardedAt: Long = 0L
  var dequeuedAt: Long = 0L
}
