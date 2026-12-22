package io.reactivecqrs.bench

import io.reactivecqrs.core.metrics.Metrics
import io.reactivecqrs.core.projection.LocalWriteTrace
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters._

private[bench] object TransactionTrace {
  private val active = new ThreadLocal[LocalWriteTrace]
  def begin(): LocalWriteTrace = {
    val trace = new LocalWriteTrace
    active.set(trace)
    trace
  }
}

/** Sustained only. ProjectionActor.runTogether emits time then count synchronously
  * on the same thread for each successful commitTogether. Keep I/O off that path. */
private[bench] final class TransactionTrace(start: Long) extends Metrics {
  private class Sample(val end: Long, val duration: Long, val projection: String, val work: String, val batches: Long, val detail: LocalWriteTrace)
  private val rows = new ConcurrentLinkedQueue[Sample]()
  private val pending = new ThreadLocal[(Long, Long)]

  override def time(name: String, tags: Map[String, String], nanos: Long): Unit =
    if (name == "reactivecqrs.projection.transaction")
      pending.set((System.nanoTime() - start, nanos))

  override def count(name: String, tags: Map[String, String], amount: Long): Unit =
    if (name == "reactivecqrs.projection.batches") {
      val sample = pending.get()
      pending.remove()
      val detail = TransactionTrace.active.get()
      TransactionTrace.active.remove()
      if (sample != null)
        rows.add(new Sample(sample._1, sample._2, tags.getOrElse("projection", ""), tags.getOrElse("work", ""), amount, detail))
    }

  override def gauge(name: String, tags: Map[String, String], value: Long): Unit = ()

  def write(path: String): Unit =
    scala.util.Using.resource(new java.io.PrintWriter(path)) { out =>
      out.println("end,duration,projection,work,batches,setup,read,write,listener,advance,finish,events,versions,due,grouped")
      rows.iterator.asScala.foreach { r =>
        val d = r.detail
        val extra = if (d == null || r.projection != "srebuilt") ",,,,,,,,," else {
          val setup = d.entered - d.began
          val advance = d.leaving - d.entered - d.listener
          val finish = d.began + r.duration - d.leaving
          s"$setup,${d.read},${d.write},${d.listener},$advance,$finish,${d.events},${d.versions},${d.dueKeys},${d.grouped}"
        }
        out.println(s"${r.end},${r.duration},${r.projection},${r.work},${r.batches},$extra")
      }
      require(!out.checkError(), "Failed to write transaction trace")
    }
}
