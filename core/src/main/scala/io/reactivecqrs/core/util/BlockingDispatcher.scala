package io.reactivecqrs.core.util

import java.util.concurrent.atomic.AtomicBoolean

import org.apache.pekko.actor.{ActorSystem, ExtendedActorSystem, Extension, ExtensionId, ExtensionIdProvider}
import org.slf4j.LoggerFactory
import scalikejdbc.ConnectionPool

import scala.concurrent.ExecutionContext
import scala.util.Try

/** F27, A6: the dispatchers of synchronous JDBC work, defined in the library's reference.conf. Each has threads of its
  * own, so projections that wait (for a lock on their tables, or a slow statement) or builds never take those that
  * commands need. Host actors that do such work run on one of them: `Props(...).withDispatcher(BlockingDispatcher.projections)`. */
object BlockingDispatcher {
  /** Aggregate owners, and the library's own short reads and writes: commands wait for them. */
  val id = "reactivecqrs.blocking-dispatcher"
  /** Projections, each on one thread at a time while it applies events or answers a query; also other subscribers of the
    * event bus that do JDBC work. */
  val projections = "reactivecqrs.projection-dispatcher"
  /** Builds of projections, the drops of what they replaced, and the online jobs: long work that nobody waits for. */
  val builds = "reactivecqrs.build-dispatcher"

  /** The dispatcher `id`, as an `ExecutionContext` for futures that do JDBC work. */
  def apply(system: ActorSystem): ExecutionContext = {
    checkPool(system)
    system.dispatchers.lookup(id)
  }

  /** Warns, once per system, when the pool has fewer connections than the dispatchers have threads together, and `more`
    * threads of builds that read aggregates. */
  private[core] def checkPool(system: ActorSystem, more: Int = 0): Unit = PoolCheck(system).check(more)
}

/** F272: when the library first runs JDBC work, whether ScalikeJDBC's default pool has as many connections as the
  * dispatchers have threads; with fewer, work waits for a connection under load and fails after the pool's wait.
  * ScalikeJDBC's own default is 8. */
private[util] final class PoolCheck(system: ExtendedActorSystem) extends Extension {
  private val warned = new AtomicBoolean()

  def check(more: Int): Unit = for {
    threads <- Try(Seq(BlockingDispatcher.id, BlockingDispatcher.projections, BlockingDispatcher.builds)
      .map(d => system.settings.config.getInt(d + ".thread-pool-executor.fixed-pool-size")))
    connections <- Try(ConnectionPool.get().settings.maxSize)
  } if (connections < threads.sum + more && warned.compareAndSet(false, true)) LoggerFactory.getLogger(classOf[PoolCheck]).warn(
    s"The JDBC pool has $connections connections, and ${threads.sum + more} threads may each want one: ${threads.head} of the blocking dispatcher, " +
      s"${threads(1)} of the projections', ${threads(2)} of the builds'" + (if (more > 0) s" and $more that read aggregates for builds" else "") +
      ". Under load, work waits for a connection and fails after the pool's wait. Make the pool larger or the dispatchers smaller " +
      "(docs/book/18-production.md, step 4)")
}

private[util] object PoolCheck extends ExtensionId[PoolCheck] with ExtensionIdProvider {
  override def lookup: ExtensionId[PoolCheck] = PoolCheck
  override def createExtension(system: ExtendedActorSystem): PoolCheck = new PoolCheck(system)
}
