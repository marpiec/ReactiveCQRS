package io.reactivecqrs.core.rebuild

import io.reactivecqrs.api._
import io.reactivecqrs.api.id.AggregateId
import io.reactivecqrs.core.cluster.SizeEstimate
import io.reactivecqrs.core.delivery.NothingToRepublish
import io.reactivecqrs.core.eventbus.EventsBusActor.{MessageAck, MessageFailed, RequestRepublish}
import io.reactivecqrs.core.eventstore.{AggregateScope, EventStoreState, RestoreFailedAtEventException, RestoreFailureSeen, RestoreFailureSource, StoredAggregate}
import io.reactivecqrs.core.metrics.ReactiveMetrics
import io.reactivecqrs.core.projection._
import io.reactivecqrs.core.rebuild.ProjectionBuilder._
import io.reactivecqrs.core.util.{DatabaseFailure, MyActorLogging}
import org.apache.pekko.actor.{Actor, ActorRef, Status, Terminated}

import java.util.concurrent.{Callable, ConcurrentHashMap, Future, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal
import io.reactivecqrs.core.util.Errors

/** The builder's messages and settings: it builds a managed projection from the event store (D57, chapter 10). */
object ProjectionBuilder {

  // Limit outstanding tasks only during startup. Once all readers are available,
  // keep the normal lookahead so a slow history does not starve other readers.
  private[rebuild] final class ReadWindow(readers: Int, serialFirst: Boolean, ramp: Boolean) {
    private var limit = if (serialFirst || ramp) 1 else readers
    def size: Int = if (limit < readers || readers == 1) limit else readers * 8
    def completedPage(count: Int): Unit = if (count > 0 && limit < readers)
      limit = if (ramp) math.min(readers, limit * 2) else readers
  }

  /** What a build delivers: the projection's subscriptions, one per aggregate type and listener kind (D58), in the order
    * of the projection's listeners. D96: a build delivers the types in that order, each whole before the next. */
  case class BuildPlan(subscriptions: Seq[(AggregateType, SubscriptionType)]) {
    val types: Seq[AggregateType] = subscriptions.map(_._1).distinct
    def kindsOf(aggregateType: AggregateType): Seq[SubscriptionType] = subscriptions.collect { case (`aggregateType`, kind) => kind }
  }

  /** How far a build got, kept so it continues after a crash (D61): the last aggregate of the bulk pass that the
    * projection applied, of the type at `typeIndex` in the plan's order (D96), or that the bulk pass is done. */
  case class BuildPosition(bulkDone: Boolean, position: Long, typeIndex: Int = 0)
  object BuildPosition {
    /** Nothing applied yet. */
    val Start: BuildPosition = BuildPosition(bulkDone = false, 0L)
  }

  /** Where a build's position is kept: the registry, per build. */
  trait BuildPositions {
    /** The position saved last. */
    def read(): BuildPosition
    /** Saves the position. */
    def save(position: BuildPosition): Unit
  }

  /** @param pageSize aggregates read from the store at once
    * @param chunkEvents events per chunk, one transaction of the projection, and at most `chunkBytes` of events (F126)
    * @param chunksInFlight chunks sent and not yet applied: the next page is read while the projection applies them
    * @param retryAfter the wait after the store or the projection failed
    * @param chunkBytes the size a chunk may have, events by their stored size and states by an estimate (B1); an event or a
    *                   state larger than that goes in a chunk of its own
    * @param pageBytes the events and states a page of the bulk pass holds at most (F126, B1), in the same sizes; a page
    *                  that reaches them ends early
    * @param restoreThreads D96: how many aggregates the bulk pass reads at once, their events and states, each on a thread
    *                       of the builder's own and with a database connection while it reads
    * @param restoreTimeout how long the bulk pass waits for an aggregate to be read, before it gives the page up and reads
    *                       it again: a connection that no longer answers would hold it for ever. Each time in a row it waits
    *                       twice as long, up to 64 times this, so an aggregate that only takes long is read in the end (F404) */
  case class BuilderSettings(pageSize: Int = 1000, chunkEvents: Int = 1000, chunksInFlight: Int = 2,
                             retryAfter: FiniteDuration = 5.seconds, pageBytes: Long = 64L * 1024 * 1024, chunkBytes: Long = 16L * 1024 * 1024,
                             restoreThreads: Int = 4, restoreTimeout: FiniteDuration = 2.minutes)

  /** F404: the bulk pass waited `restoreTimeout` for an aggregate; `started`: its read had a thread (F410). */
  private class ReadTookTooLong(message: String, val started: Boolean) extends RuntimeException(message)

  /** To `reportTo`: the projection is live and has applied every event committed before it went live, or recorded a
    * failure for it (D20a). */
  case object BuildCaughtUp

  /** Answered by a projection's supervisor too (F152): CR-7, at once, with the status its running builder reported last. */
  case object GetBuildStatus
  /** `phase`: `Bulk`, `GoingLive`, `Reconciling` or `CaughtUp` from a builder (`Starting` before its first report); from
    * the supervisor without one, `Waiting` (a build waits for its turn, a restart, or, with `heldBy` saying why, a hold of
    * full builds: CR-2) or `NoBuild`. `position`: how far the pass got, an aggregate id of the type at `typeIndex` (D96: the
    * types go one at a time, in the order of the projection's listeners, `types` of them; both 0 without a builder). `reportedAt` (CR-7): when the
    * builder reported these numbers, which it does after each chunk and every 2 s; a builder in a long read reports late.
    * CR-8, where the builder's time went: `readingMillis` reading the store (pages of aggregates, and what the gaps and the
    * reconciliation read), `replayingMillis` making the bulk pass's items (reading each aggregate's events and restoring
    * states, on `restoreThreads` threads), `waitingMillis` waiting for the projection to apply its chunks or go live. The
    * rest is the builder's own work and its waits to retry.
    * D98, how far the build is and whether it moves: `aggregatesRead` of `aggregatesTotal`, the aggregates of its types the
    * pass at work has read and has to read (the bulk pass, then the reconciliation, which walks them again; a bulk pass
    * that continued after a stop counts those before its position as read; both 0 until the store counted them, and
    * without a builder). `lastProgressAt`: when the projection last applied a chunk or the builder last read a page.
    * `retrying`, since `retryingSince`: why it does not move now, while it tries again by itself: the store cannot be
    * read, the projection cannot apply a chunk, or, from the supervisor, the builder or the build's instance stopped
    * and starts again; None once it moved. `retryingKind`: the code of the `DatabaseFailure` it was refused with; None
    * when the failure is not the database's, so waiting alone may not end it. */
  case class BuildStatus(phase: String, position: Long, eventsSent: Long, gapsFilled: Long, handedOver: Long, unreadable: Long,
                         heldBy: Option[String] = None, reportedAt: Option[java.time.Instant] = None,
                         readingMillis: Long = 0, replayingMillis: Long = 0, waitingMillis: Long = 0, typeIndex: Int = 0,
                         types: Int = 0, aggregatesTotal: Long = 0, aggregatesRead: Long = 0,
                         lastProgressAt: Option[java.time.Instant] = None, retrying: Option[String] = None,
                         retryingSince: Option[java.time.Instant] = None, retryingKind: Option[String] = None)
  object BuildStatus {
    /** No build runs. */
    val NoBuild: BuildStatus = BuildStatus("NoBuild", 0, 0, 0, 0, 0)
    /** A build waits, at `position`, held for `heldBy` if given. */
    def waiting(position: Long, heldBy: Option[String] = None): BuildStatus = BuildStatus("Waiting", position, 0, 0, 0, 0, heldBy)
  }

  /** CR-7: to its `reportTo`, the builder's status now. */
  private[rebuild] case class BuildStatusReport(status: BuildStatus)

  private case object Retry
  private case object ReportStatus

  /** F358: how many aggregates that cannot be read a builder logs with the whole exception; the others get a line each. */
  private[rebuild] val UnreadableLoggedWhole = 20
}

/**
  * Builds a projection from the event store, delivering only to it (D58), in chunks of many aggregates (D61):
  *
  *  1. The bulk pass (D96) delivers the projection's aggregate types in the order of its listeners, each whole before the
  *     next, and every aggregate of a type whole: for a state listener its final state (snapshot plus tail, D62), for the
  *     others its events in version order, undone and undo events too, as live delivery sent them (D60). It reads a page
  *     of the type's aggregates, then their events and states on `restoreThreads` threads; the projection gets them in
  *     the aggregates' order. Nothing in it follows the order of events across aggregates: a projection may depend only
  *     on each aggregate's own order and on the order of its listeners' types. Meanwhile the projection acknowledges the
  *     bus's deliveries without applying them (`BuildFromStore`): their events are in the store. D97: an aggregate that
  *     fits one part is read once, its events and its state together; a longer one is read a part at a time, its state
  *     first, so the build never holds an aggregate's whole history.
  *  2. `GoLive`: from then on the projection applies the bus's deliveries.
  *  3. The reconciliation compares every aggregate's version with the projection's and delivers what it lacks: the events
  *     committed after the bulk pass read their aggregate.
  *
  * Missing versions the projection reports (`ChunkApplied.gaps`, `RequestRepublish`) are read again by version. The
  * position of the bulk pass is saved after each chunk the projection applied, so a build continues after a crash
  * and repeats at most the chunks in flight; the projection's own versions make that repetition harmless. Reads are
  * synchronous: create the builder on the builds' dispatcher. Only the bulk pass's reads of aggregates run on threads of
  * its own, and it waits for them; everything else stays on the builder's thread.
  *
  * CR-4: with `restoreFailures` (the build it builds), an aggregate it cannot restore or read is recorded in the store
  * (`EventStoreState.recordRestoreFailure`), in any phase. CR-7: with `reportStatus`, it tells `reportTo` its status
  * (`BuildStatusReport`) as it starts, after each chunk applied, at each phase and every 2 s, so its supervisor answers
  * status questions without waiting on its reads.
  */
class ProjectionBuilder(target: ActorRef, subscriberName: String, plan: BuildPlan, eventStore: EventStoreState,
                        subscriptionsState: SubscriptionsState, sources: Map[AggregateType, ReplaySource], positions: BuildPositions,
                        reportTo: ActorRef, settings: BuilderSettings = BuilderSettings(), targeted: Option[AggregateScope] = None,
                        restoreFailures: Option[RestoreFailureSource.Build] = None, reportStatus: Boolean = false)
  extends Actor with MyActorLogging {

  // A targeted rebuild (D63) delivers the aggregates in scope to a projection that is live already: no BuildFromStore,
  // no GoLive.
  private val scope = targeted.getOrElse(AggregateScope.All)

  private sealed trait Phase
  private case object Bulk extends Phase
  private case object GoingLive extends Phase
  private case object Reconciling extends Phase
  private case object CaughtUp extends Phase

  // The bulk pass's position a chunk reaches once applied: a type of the plan and an aggregate of it; None for the
  // chunks of gaps and of the reconciliation, which save none.
  private case class Reached(typeIndex: Int, position: Long)
  private val NoPosition = Reached(-1, -1L)

  private var phase: Phase = Bulk
  private var typeIndex = 0 // the bulk pass's type, in the plan's order
  private var position = 0L // the pass's read position: an aggregate id
  private var readAll = false
  private var waitingToRetry = false
  // Chunks to send with the position the bulk pass reaches once each is applied, and those sent, oldest first.
  private val ready = mutable.Queue[(ApplyChunk, Reached)]()
  private val inFlight = mutable.Queue[(ApplyChunk, Reached)]()
  // F223: what the gaps and the reconciliation lack (the gaps first), read a chunk's worth of aggregates at a time when
  // nothing else is ready, so memory holds a few chunks, not every missing event of a page; D97: and the aggregates of a
  // bulk page longer than a part, a part at a time. Its chunks, and those to send again, go before a bulk page's
  // (`first`); they save no position, and a page's chunks wait until it is empty, so no position saved passes an
  // aggregate not yet sent whole.
  private val work = mutable.Queue[Work]()
  private val first = mutable.Queue[(ApplyChunk, Reached)]()
  private var chunkIds = 0L
  private var outstanding = 0 // items the projection handed to its queues, not answered yet

  private var eventsSent = 0L
  private var gapsFilled = 0L
  private var handedOver = 0L
  private var unreadable = 0L
  // F358: the aggregates whose failure this builder logged: each is logged once, not per kind of listener and pass, and
  // only the first of them with the whole exception.
  private val unreadableLogged = mutable.Set[Long]()

  private val reports = if (reportStatus) Some(context.system.scheduler.scheduleWithFixedDelay(2.seconds, 2.seconds, self, ReportStatus)(context.dispatcher)) else None

  // D96: the threads the bulk pass reads its aggregates on, when more than one.
  private val readers = math.max(1, settings.restoreThreads)
  private val readWindow = new ReadWindow(readers,
    context.system.settings.config.getBoolean("reactivecqrs.rebuild.serial-first-page"),
    context.system.settings.config.getBoolean("reactivecqrs.rebuild.ramp-readers"))
  private val restorers = new ThreadPoolExecutor(readers, readers, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue[Runnable]())
  // F410: the reads that have a thread now, those given up among them, and since when.
  private val underWay = new ConcurrentHashMap[Callable[_], (StoredAggregate, Long)]()

  // CR-8: where the time went, in nanoseconds, and since when the builder waits for the projection.
  private var reading = 0L
  private var replaying = 0L
  private var waiting = 0L
  private var idleSince = Option.empty[Long]

  // D98: how far the pass at work is, in aggregates of the plan's types. `aggregatesTotal` and, for a bulk pass that
  // continued after a stop, `aggregatesBefore` its position are counted when a status is first asked for in the pass
  // (None until the store could count them); `aggregatesRead` are those its pages read since.
  private var aggregatesTotal = Option.empty[Long]
  private var aggregatesBefore = 0L
  private var aggregatesRead = 0L
  private var passStart = (0, 0L) // the type and the position the bulk pass began or continued at
  // When the build last moved, and why it does not move now, since when (the store or the projection failed; it retries)
  private var lastProgressAt = java.time.Instant.now
  private var retrying = Option.empty[(String, java.time.Instant, Option[String])] // why, since when, the database's kind

  // M1: the time of each phase; a targeted rebuild and a catch-up, which have the reconciliation alone, apart. A phase a
  // stop interrupted is measured from where it went on.
  private var phaseSince = System.nanoTime()
  private def enter(next: Phase): Unit = {
    val now = System.nanoTime()
    ReactiveMetrics(context.system).metrics.time("reactivecqrs.build.phase", Map("projection" -> restoreFailures.fold(subscriberName)(_.projection),
      "phase" -> (if (targeted.isDefined) "Targeted" else phase.toString)), now - phaseSince)
    phaseSince = now
    phase = next
  }

  override def postStop(): Unit = {
    reports.foreach(_.cancel())
    restorers.shutdownNow()
  }

  private def status: BuildStatus = {
    countAggregates()
    val read = aggregatesBefore + aggregatesRead
    BuildStatus(phase.toString, position, eventsSent, gapsFilled, handedOver, unreadable,
      reportedAt = Some(java.time.Instant.now), readingMillis = reading / 1000000, replayingMillis = replaying / 1000000,
      waitingMillis = waiting / 1000000, typeIndex = math.min(typeIndex, plan.types.size), types = plan.types.size,
      // Aggregates created since the count are read too: the total never falls behind what was read
      aggregatesTotal = aggregatesTotal.fold(0L)(math.max(_, read)), aggregatesRead = if (aggregatesTotal.isDefined) read else 0L,
      lastProgressAt = Some(lastProgressAt), retrying = retrying.map(_._1), retryingSince = retrying.map(_._2),
      retryingKind = retrying.flatMap(_._3))
  }

  // Once a pass; a store that cannot count now is asked again at the next status, and the build goes on meanwhile.
  private def countAggregates(): Unit = if (aggregatesTotal.isEmpty && phase != CaughtUp) try {
    val totals = plan.types.map(eventStore.aggregatesCount(_, scope))
    val (startType, startPosition) = passStart
    aggregatesBefore =
      if (phase == Reconciling) 0L
      else totals.take(startType).sum +
        (if (startPosition > 0 && startType < plan.types.size) eventStore.aggregatesCount(plan.types(startType), scope, Some(AggregateId(startPosition))) else 0L)
    aggregatesTotal = Some(totals.sum)
  } catch {
    case NonFatal(e) => log.debug("Building " + subscriberName + " could not count its aggregates yet: " + Errors.describe(e))
  }

  private def moved(): Unit = {
    lastProgressAt = java.time.Instant.now
    retrying = None
  }

  private def stuck(what: String, e: Throwable): Unit = stuck(what + ": " + Errors.describe(e), DatabaseFailure.of(e))

  private def stuck(why: String, kind: Option[DatabaseFailure]): Unit =
    retrying = Some((why, retrying.fold(java.time.Instant.now)(_._2), kind.map(_.code)))

  private def reads[T](body: => T): T = timed(body)(reading += _)
  private def replays[T](body: => T): T = timed(body)(replaying += _)
  private def timed[T](body: => T)(spent: Long => Unit): T = {
    val start = System.nanoTime()
    try body finally spent(System.nanoTime() - start)
  }

  // Between messages the builder waits for the projection: to apply a chunk, to answer an item handed over, or to go
  // live. A wait for its own retry is not counted.
  private def idle(): Unit = idleSince = if (waitingToRetry) None else Some(System.nanoTime())

  private def report(): Unit = if (reportStatus) reportTo ! BuildStatusReport(status)

  override def preStart(): Unit = {
    context.watch(target)
    val start = positions.read()
    if (start.bulkDone) {
      goLive()
    } else {
      position = start.position
      typeIndex = start.typeIndex
      passStart = (typeIndex, position)
      report()
      if (targeted.isEmpty) target ! BuildFromStore(self)
      log.info((if (targeted.isDefined) "Rebuilding " + scope + " of " else "Building ") + subscriberName +
        (if (position > 0 || typeIndex > 0) " from position " + position + " of type " + typeIndex else "") +
        ", a type at a time in its listeners' order: " + plan.types.map(_.simpleName).mkString(", ") + " (D96)")
      pump()
    }
    idle()
  }

  override def receive: Receive = { case message =>
    idleSince.foreach(since => waiting += System.nanoTime() - since)
    handle.applyOrElse(message, unhandled)
    idle()
  }

  private val handle: Receive = {
    case ChunkApplied(id, gaps, handed) =>
      inFlight.dequeueFirst(_._1.id == id).foreach { case (_, reached) =>
        if (phase == Bulk && reached.position >= 0) save(BuildPosition(bulkDone = false, reached.position, reached.typeIndex))
      }
      outstanding += handed
      handedOver += handed
      moved()
      fill(gaps.map(gap => (gap.aggregateType, gap.aggregateId, gap.from)))
      pump()
      report()
    case _: MessageAck | _: MessageFailed =>
      outstanding -= 1
      pump()
    case RequestRepublish(_, aggregateType, aggregateId, from) =>
      fill(Seq((aggregateType, aggregateId, from)))
      pump()
    case ProjectionLive if phase == GoingLive =>
      log.info("Projection " + subscriberName + " is live; reconciling it with the store")
      moved()
      reconcile()
    case Status.Failure(e) =>
      // The projection could not take a chunk (its store is down): the chunks in flight are sent again, after a wait.
      log.warning("Projection " + subscriberName + " failed on a chunk, sending it again in " + settings.retryAfter + ": " + Errors.describe(e))
      stuck("the projection could not apply a chunk", e)
      inFlight.reverseIterator.foreach(sent => first.prepend(sent)) // re-sent first, in their order
      inFlight.clear()
      retryLater()
    case Retry =>
      waitingToRetry = false
      pump()
    case GetBuildStatus => sender() ! status
    case ReportStatus => report()
    case Terminated(`target`) =>
      log.warning("Projection " + subscriberName + " stopped; its build stops")
      context.stop(self)
  }

  // Sends what is ready while the window has room, reads the next page when nothing is (also past pages that give
  // nothing to send, such as aggregates the projection has whole), and moves to the next phase when the pass is read
  // and every chunk and handed-over item is answered.
  private def pump(): Unit = if (!waitingToRetry) {
    var more = true
    while (more) {
      var next = if (inFlight.size < settings.chunksInFlight) nextChunk() else None
      while (next.isDefined) {
        val sent = next.get
        target ! sent._1
        eventsSent += sent._1.items.map(item => math.max(item.events.size, 1)).sum
        inFlight.enqueue(sent)
        next = if (inFlight.size < settings.chunksInFlight) nextChunk() else None
      }
      more = inFlight.size < settings.chunksInFlight && nothingToSend && !readAll && readNextPage()
    }
    if (readAll && nothingToSend && inFlight.isEmpty && outstanding == 0) phase match {
      case Bulk => goLive()
      case Reconciling =>
        enter(CaughtUp)
        log.info("Projection " + subscriberName + " is built: " + eventsSent + " events delivered, " + gapsFilled + " gaps filled, " +
          handedOver + " items applied one at a time, " + unreadable + " unreadable")
        report()
        reportTo ! BuildCaughtUp
        context.stop(self)
      case _ => ()
    }
  }

  private def nothingToSend: Boolean = first.isEmpty && ready.isEmpty && work.isEmpty

  // The next chunk to send: one sent before and not taken, one made from the next aggregates missing versions, a page's.
  // F312: when the store cannot be read for what an aggregate lacks, nothing more is sent until it is read again (the
  // gaps go before a page's chunks).
  private def nextChunk(): Option[(ApplyChunk, Reached)] = {
    var readable = true
    while (readable && first.isEmpty && work.nonEmpty) {
      val (items, read) = aChunkOfWork()
      readable = read
      chunked(items.map(_ -> -1L), -1L).foreach { case (chunk, _) => first.enqueue(chunk -> NoPosition) }
    }
    if (first.nonEmpty) Some(first.dequeue()) else if (readable && ready.nonEmpty) Some(ready.dequeue()) else None
  }

  // The items of the next aggregates waiting, until they fill a chunk: small aggregates share one. F312: a transient
  // failure of the store leaves the aggregate waiting, read again after `retryAfter` (false), as a page is; before
  // F223's lazy reads it was a page's, and a builder stopped by it would start the reconciliation again.
  private def aChunkOfWork(): (Seq[ChunkItem], Boolean) = {
    val items = Vector.newBuilder[ChunkItem]
    var (events, bytes) = (0, 0L)
    var read = true
    while (read && work.nonEmpty && events < settings.chunkEvents && bytes < settings.chunkBytes) {
      try {
        val head = work.head
        val made = reads(head.next())
        moved()
        if (head.done) work.dequeue()
        items ++= made
        events += made.map(item => math.max(item.events.size, 1)).sum
        bytes += made.map(_.bytes).sum
      } catch {
        case NonFatal(e) =>
          log.error(e, "Building " + subscriberName + " could not read what an aggregate lacks; trying again in " + settings.retryAfter)
          stuck("the store could not be read", e)
          retryLater()
          read = false
      }
    }
    (items.result(), read)
  }

  private def goLive(): Unit = {
    save(BuildPosition(bulkDone = true, 0L))
    if (targeted.isDefined) reconcile() else {
      enter(GoingLive)
      report()
      target ! GoLive
    }
  }

  private def reconcile(): Unit = {
    if (targeted.isDefined) phase = Reconciling else enter(Reconciling)
    // The reconciliation walks every aggregate again: counted anew, as some were created since
    aggregatesTotal = None
    aggregatesRead = 0L
    report()
    position = 0L
    readAll = false
    pump()
  }

  // Reads one page of the current pass into `ready`; false when the store failed, to be tried again later. D96: the bulk
  // pass reads its types one after another; a type is done at its last page.
  private def readNextPage(): Boolean = try {
    val (items, long, reached, count, cut) = phase match {
      case Bulk if typeIndex >= plan.types.size => (Nil, Nil, position, 0, false)
      case Bulk =>
        val aggregates = reads(eventStore.aggregatesOf(Seq(plan.types(typeIndex)), AggregateId(position), settings.pageSize, scope))
        replays(wholeAggregates(aggregates))
      case _ =>
        val (made, last, read) = reads(behind(eventStore.aggregatesOf(plan.types, AggregateId(position), settings.pageSize, scope)))
        (made, Nil, last, read, false)
    }
    val lastPage = count < settings.pageSize && !cut // a page its bytes ended is short, but not the last (F126)
    aggregatesRead += count
    waitedInVain = 0
    moved()
    work ++= long
    chunked(items, reached).foreach { case (chunk, at) => ready.enqueue(chunk -> Reached(typeIndex, at)) }
    position = reached
    if (phase == Bulk) readWindow.completedPage(count)
    if (phase == Bulk && lastPage && typeIndex + 1 < plan.types.size) {
      typeIndex += 1
      position = 0L
    } else readAll = lastPage
    true
  } catch {
    case slow: ReadTookTooLong =>
      if (slow.started) waitedInVain += 1
      log.error("Building " + subscriberName + ": " + slow.getMessage)
      stuck(slow.getMessage, Some(DatabaseFailure.Timeout))
      retryLater()
      false
    case NonFatal(e) =>
      log.error(e, "Building " + subscriberName + " could not read the store at position " + position + "; trying again in " + settings.retryAfter)
      stuck("the store could not be read", e)
      retryLater()
      false
  }

  // F404: longer each time in a row; the read given up before may go on, as a driver need not heed an interrupt.
  private var waitedInVain = 0
  private def restoreTimeout: FiniteDuration = settings.restoreTimeout * (1L << math.min(waitedInVain, 6))

  private def retryLater(): Unit = if (!waitingToRetry) {
    waitingToRetry = true
    context.system.scheduler.scheduleOnce(settings.retryAfter, self, Retry)(context.dispatcher)
  }

  // ************** The bulk pass

  // D96: each aggregate whole, for each of its listener kinds, from its first version: its final state for a state
  // listener (D62), its events in parts for the others, with what cannot be read failing its subscription. Read on
  // `restoreThreads` threads until the items reach `pageBytes`; the items are made here, in the aggregates' order. B3: a
  // long history holds up only its own thread: the others read on past it, and what they read waits, within `pageBytes`.
  // D97: an aggregate longer than one part goes to `work` after its first part, to be read a part at a time before the
  // page's chunks go. Returns the items, those aggregates, the last aggregate read, how many were read and whether the
  // bytes ended the page.
  private def wholeAggregates(aggregates: Seq[StoredAggregate]): (Seq[(ChunkItem, Long)], Seq[Work], Long, Int, Boolean) = {
    val items = Vector.newBuilder[(ChunkItem, Long)]
    val long = Vector.newBuilder[Work]
    var done = 0
    firstSteps(aggregates) { (read, at, step) =>
      val made = settledStep(read, at, step)
      if (read.done) {
        // A chunk with only some of an aggregate's items reaches the aggregate before it: a build resumed from it reads
        // this one again whole, and the projection skips the versions it has.
        items ++= made.init.map(_ -> (read.id.asLong - 1)) ++ made.lastOption.map(_ -> read.id.asLong)
      } else long += new Reading(read, made)
      done += 1
    }
    (items.result(), long.result(), aggregates.take(done).lastOption.map(_.aggregateId.asLong).getOrElse(position), done, done < aggregates.size)
  }

  // Takes the first step of each aggregate and hands it to `taken` on this thread, in the aggregates' order, from the first
  // one on, until what was read reaches `pageBytes`. Discard speculative results on a cut or retry.
  private def firstSteps(aggregates: Seq[StoredAggregate])(taken: (AggregateRead, AggregateVersion, Step) => Unit): Unit = {
    val bytes = new AtomicLong()
    def weight(step: Step): Long = step.toOption.iterator.flatMap(_.iterator).flatMap(_._2.toOption)
      .flatMap(_.items.iterator).map(_.bytes).sum
    // Always read the first aggregate. A faster later reader can fill the page before it starts.
    def stepOf(a: StoredAggregate): Option[(AggregateRead, AggregateVersion, Step)] = if (a != aggregates.head && bytes.get >= settings.pageBytes) None else {
      val read = new AggregateRead(a.aggregateType, a.aggregateId, plan.kindsOf(a.aggregateType), AggregateVersion(1), a.squashedUpTo, Some(a.version))
      val at = read.at
      // F375: propagate fatal failures to the builder thread as well.
      val step: Step = try Success(read.step()) catch { case e: Throwable => Failure(e) }
      bytes.addAndGet(weight(step))
      Some((read, at, step))
    }
    type Result = Option[(AggregateRead, AggregateVersion, Step)]
    class ReadTask(a: StoredAggregate) extends Callable[Result] {
      def call(): Result = {
        underWay.put(this, (a, System.nanoTime()))
        try stepOf(a) finally underWay.remove(this)
      }
    }
    val pending = mutable.Queue.empty[(StoredAggregate, ReadTask, Future[Result])]
    val remaining = aggregates.iterator
    // Keep fast readers busy behind a slow prefix without submitting a future for every listed id.
    // Bound submissions rather than changing the executor. A failed page retries with
    // the same limit. A byte-limited page counts as soon as it makes progress.
    val window = readWindow.size
    var accepted = 0L
    try {
      var more = true
      while (more) {
        while (pending.size < window && remaining.hasNext && (pending.isEmpty || bytes.get < settings.pageBytes)) {
          val a = remaining.next()
          val task = new ReadTask(a)
          pending.enqueue((a, task, restorers.submit(task)))
        }
        if (pending.isEmpty) more = false
        else {
          val (a, asked, answer) = pending.front
          val result = try answer.get(restoreTimeout.toNanos, TimeUnit.NANOSECONDS) catch {
            case _: TimeoutException => throw tookTooLong(a, started = underWay.containsKey(asked) || answer.isDone)
          }
          pending.dequeue()
          result match {
            case None => more = false
            case Some((read, at, step)) =>
              taken(read, at, step)
              accepted += weight(step)
              more = accepted < settings.pageBytes
          }
        }
      }
    } finally {
      // Future.get leaves the timed-out task in the queue. Interrupt it too. A driver that
      // ignores interruption still occupies its original slot, never a new pool per retry.
      pending.foreach(_._3.cancel(true))
      if (pending.nonEmpty) restorers.purge()
    }
  }

  private def tookTooLong(a: StoredAggregate, started: Boolean): ReadTookTooLong = {
    def name(a: StoredAggregate): String = a.aggregateType.simpleName + " " + a.aggregateId.asLong
    new ReadTookTooLong(if (started) "reading " + name(a) + " of " + a.version.asInt + " events took longer than " + restoreTimeout.toCoarsest + "; it is read again"
      else "waited " + restoreTimeout.toCoarsest + " to read " + name(a) + ", as all " + readers + " readers are still busy, with " +
        underWay.values.toArray(Array.empty[(StoredAggregate, Long)]).sortBy(_._2).map { case (b, since) => name(b) + " for " + (System.nanoTime() - since).nanos.toSeconds + " s" }.mkString(", ") +
        "; it tries again. Reads that the database never answers end with socketTimeout in the JDBC URL (F186)", started)
  }

  // F117: a store that cannot be read now (the connection lost, the database restarting or short of resources) is read
  // again later, as a page is; only what cannot be read at all fails its subscription. In a page this retries the page;
  // in a gap fill the builder stops and its supervisor starts it again from the saved position.

  // CR-4: what the subscription's failure says: the aggregate cannot be restored (a handler failed on one of its events),
  // or one of its events cannot be read.
  private def failureText(e: Throwable): String = {
    val at = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).take(10).collectFirst { case r: RestoreFailedAtEventException => r }
    (if (at.exists(!_.unreadable)) "the aggregate cannot be restored: " else "a stored event cannot be read: ") +
      Errors.describe(at.flatMap(r => Option(r.getCause)).getOrElse(e))
  }

  private def record(aggregateType: AggregateType, id: AggregateId, e: Throwable): Unit =
    recordSeen(aggregateType, id, build => RestoreFailureSeen.of(id, aggregateType, build, e))

  private def recordSeen(aggregateType: AggregateType, id: AggregateId, seen: RestoreFailureSource.Build => RestoreFailureSeen): Unit = restoreFailures.foreach { build =>
    try {
      val failure = seen(build)
      if (eventStore.recordRestoreFailure(failure)) log.warning("Building " + subscriberName + ": " + aggregateType.simpleName + " " + id.asLong +
        (if (failure.errorClass == "missing versions") ": " + failure.error else " cannot be restored") + "; it is recorded (restoreFailures)")
    } catch {
      case NonFatal(failure) => log.warning("Building " + subscriberName + " could not record that aggregate " + id.asLong + " cannot be restored: " + Errors.describe(failure))
    }
  }

  private def item(kind: SubscriptionType, aggregateType: AggregateType, id: AggregateId, events: Seq[EventInfo[Any]], state: Option[Any],
                   startsAtSquash: Boolean): ChunkItem = {
    val withEvents = if (kind == SubscriptionType.AGGREGATES) Nil else events
    ChunkItem(kind, aggregateType, id, events.head.version, events.last.version, withEvents, state, startsAtSquash)
  }

  // ************** The reconciliation, and missing versions

  // Every aggregate whose stored version is above the projection's, for each listener kind.
  private def behind(aggregates: Seq[StoredAggregate]): (Seq[(ChunkItem, Long)], Long, Int) = {
    val missing = plan.subscriptions.flatMap { case (aggregateType, kind) =>
      val ofType = aggregates.filter(_.aggregateType == aggregateType)
      val applied = subscriptionsState.lastVersions(subscriberName, kind, ofType.map(_.aggregateId))
      ofType.collect { case a if a.version > applied(a.aggregateId) => (a, kind, applied(a.aggregateId)) }
    }
    missing.foreach { case (aggregate, kind, applied) =>
      work.enqueue(new Reading(new AggregateRead(aggregate.aggregateType, aggregate.aggregateId, Seq(kind), AggregateVersion(applied.asInt + 1),
        aggregate.squashedUpTo, Some(aggregate.version))))
    }
    (Nil, aggregates.lastOption.map(_.aggregateId.asLong).getOrElse(position), aggregates.size)
  }

  // What a read gave, on the builder's thread: versions missing from the store fail the subscription there (CR-6);
  // what cannot be read at all fails it too, recorded (CR-4); a store that cannot be read now throws, so the page or the
  // gap is read again later (F117).
  private def settled(aggregateType: AggregateType, id: AggregateId, kind: SubscriptionType, from: AggregateVersion, read: Try[Read]): Seq[ChunkItem] =
    read match {
      case Success(Read(items, missing, unreadableAt)) =>
        items ++ missing.map { case (start, end) => missingItem(kind, aggregateType, id, start, end, MissingVersions.fromStore(start, end)) } ++
          unreadableAt.map { case (version, e) => unreadableItem(aggregateType, id, kind, version, e) }
      case Failure(e) if NonFatal(e) && !Errors.transient(e) => Seq(unreadableItem(aggregateType, id, kind, from, e))
      case Failure(e) => throw e
    }

  // A step of an `AggregateRead`, settled for each of its kinds; one that failed for good ends the aggregate there.
  private def settledStep(read: AggregateRead, at: AggregateVersion, step: Try[Seq[(SubscriptionType, Try[Read])]]): Seq[ChunkItem] = step match {
    case Success(byKind) => byKind.flatMap { case (kind, result) => settled(read.aggregateType, read.id, kind, at, result) }
    case Failure(e) if NonFatal(e) && !Errors.transient(e) =>
      read.finish()
      read.kinds.map(kind => unreadableItem(read.aggregateType, read.id, kind, at, e))
    case Failure(e) => throw e
  }

  // F82: the subscription fails at `version`, visibly, recorded (CR-4).
  private def unreadableItem(aggregateType: AggregateType, id: AggregateId, kind: SubscriptionType, version: AggregateVersion, e: Throwable): ChunkItem = {
    unreadable += 1
    if (unreadableLogged.add(id.asLong)) {
      val line = "Building " + subscriberName + ": " + aggregateType.simpleName + " " + id.asLong + " cannot be read from version " + version.asInt
      if (unreadableLogged.size <= ProjectionBuilder.UnreadableLoggedWhole) log.error(e, line)
      else log.error(line + ": " + Errors.describe(e) + " (the build's restore failures list each: restoreFailures)")
    }
    record(aggregateType, id, e)
    ChunkItem(kind, aggregateType, id, version, version, Nil, None, unreadable = Some(failureText(e)))
  }

  // What a read of one aggregate's versions gave: the items, the versions missing from the store, and a version whose
  // event cannot be read, with why.
  private case class Read(items: Seq[ChunkItem], missing: Option[(AggregateVersion, AggregateVersion)] = None,
                          unreadableAt: Option[(AggregateVersion, Throwable)] = None)

  // A step of an `AggregateRead`: what it gave for each kind.
  private type Step = Try[Seq[(SubscriptionType, Try[Read])]]

  // B1: a state is held in memory as an event is, so it counts: about its size as JSON, up to a page's.
  private def sizeOf(root: Option[Any]): Long = root.fold(0L)(SizeEstimate.likely(_, settings.pageBytes))

  // ************** Reading an aggregate (D97)

  // What `work` holds: the items it gives next, until it is done. A read that fails for a moment leaves it as it was, to
  // be read again.
  private trait Work {
    def next(): Seq[ChunkItem]
    def done: Boolean
  }

  private final class Once(read: () => Seq[ChunkItem]) extends Work {
    private var taken = false
    def next(): Seq[ChunkItem] = {
      val made = read()
      taken = true
      made
    }
    def done: Boolean = taken
  }

  // An aggregate read a part at a time, its items made on the builder's thread; `firstItems` are those of the step taken
  // on the bulk pass's threads.
  private final class Reading(read: AggregateRead, firstItems: Seq[ChunkItem] = Nil) extends Work {
    private var pending = firstItems
    def next(): Seq[ChunkItem] =
      if (pending.nonEmpty) {
        val made = pending
        pending = Nil
        made
      } else {
        val at = read.at
        settledStep(read, at, Try(read.step()))
      }
    def done: Boolean = pending.isEmpty && read.done
  }

  // Versions a projection lacks, read from `from` to the newest (`fill`).
  private final class GapFill(aggregateType: AggregateType, id: AggregateId, from: AggregateVersion) extends Work {
    private var reading = Option.empty[Reading]
    private var gave = false
    def next(): Seq[ChunkItem] = {
      val current = reading.getOrElse {
        val created = new Reading(new AggregateRead(aggregateType, id, plan.kindsOf(aggregateType), from, eventStore.squashedVersion(id), None))
        reading = Some(created)
        created
      }
      val made = current.next()
      gave = gave || made.nonEmpty
      // CR-4: an aggregate removed meanwhile (by an operator, chapter 18) has nothing to give: a retry of its failure
      // clears it, as the owner's answer does after the build.
      if (!gave && current.done && eventStore.storedVersion(id).isEmpty) target ! NothingToRepublish(id, AggregateVersion.ZERO)
      made
    }
    def done: Boolean = reading.exists(_.done)
  }

  private object LongerThanAPart extends RuntimeException("longer than a part", null, false, false)

  // One aggregate's versions from `from` on, for some of its listener kinds, read a part at a time (`step`), so a build
  // holds a part of an aggregate, never its whole history. It touches nothing of the builder's, so the bulk pass steps
  // aggregates on threads of its own.
  //  - The first step reads an aggregate that fits one part whole: when its listeners take its events and a state, from
  //    one read of its history, which gives both (`ReplaySource.reading`).
  //  - Otherwise the state comes first, at the version the parts reach (as listed, or the newest), and the parts follow by
  //    version, each carrying it, as an owner's re-published parts do. A state that cannot be restored leaves the
  //    aggregate to `readItems` (whole, as before D97), so its subscription fails where it did.
  // A range from below the squash point starts at the squash event (D51), which starts the subscription (F98). A step
  // that fails for a moment (F117) can be taken again: what it changed still holds.
  private final class AggregateRead(val aggregateType: AggregateType, val id: AggregateId, val kinds: Seq[SubscriptionType],
                                    from: AggregateVersion, squashedUpTo: Option[AggregateVersion], listed: Option[AggregateVersion]) {
    private val eventKinds = kinds.filter(_ != SubscriptionType.AGGREGATES)
    private val wantsState = kinds.exists(_ != SubscriptionType.EVENTS)
    private var squashed = squashedUpTo
    private var next = squashed.filter(_ > from).getOrElse(from)
    private var state = Option.empty[(AggregateVersion, Option[Any])] // the version the parts reach, and the state then
    private var stateSize = -1L // its size, once known: each part of a long aggregate carries the same state
    private var started = false
    private var stateGiven = false
    private var finished = false

    /** The version the next step starts at. */
    def at: AggregateVersion = next
    def done: Boolean = finished
    def finish(): Unit = finished = true

    def step(): Seq[(SubscriptionType, Try[Read])] = {
      val whole = if (started) None else readOnce()
      started = true
      whole match {
        case Some(read) =>
          finished = true
          read
        case None if wantsState && state.isEmpty && !stateFirst() =>
          val read = kinds.map(kind => kind -> Try(readItems(aggregateType, id, kind, from, squashedUpTo, listed)))
          read.collectFirst { case (_, Failure(e)) if Errors.transient(e) => throw e }
          finished = true
          read
        case None => readPart()
      }
    }

    // An aggregate listed at a version that fits one part, whose listeners take events and a state: one read. None to
    // read it by parts: longer than a part in bytes, squashed since it was listed, missing versions (CR-6), or an event
    // that cannot be read or handled.
    private def readOnce(): Option[Seq[(SubscriptionType, Try[Read])]] =
      listed.filter(v => wantsState && eventKinds.nonEmpty && v >= next && v.asInt - next.asInt < settings.chunkEvents).flatMap { v =>
        val own = Vector.newBuilder[(EventInfo[Any], Int)]
        var bytes = 0L
        Try(sources(aggregateType).reading(id, v) { (event, size) =>
          if (event.version >= next) {
            own += event -> size
            bytes += size
            if (bytes > settings.chunkBytes) throw LongerThanAPart
          }
        }) match {
          case Failure(e) if (e ne LongerThanAPart) && Errors.transient(e) => throw e
          case Failure(_) => None
          case Success(root) =>
            val read = own.result()
            if (read.map(_._1.version.asInt) != (next.asInt to v.asInt)) None
            else Some(kinds.map {
              case SubscriptionType.AGGREGATES => SubscriptionType.AGGREGATES -> Success(Read(Seq(stateItem(v, Option(root)))))
              case kind => kind -> Success(Read(Seq(partItem(kind, read, Option(root)))))
            })
        }
      }

    // The state the parts carry, first: false when it cannot be restored.
    private def stateFirst(): Boolean = Try(listed match {
      case Some(v) => v -> Option(sources(aggregateType).stateAt(id, Some(v)))
      case None =>
        val (v, root) = sources(aggregateType).newest(id)
        v -> Option(root)
    }) match {
      case Success(read) =>
        state = Some(read)
        true
      case Failure(e) if Errors.transient(e) => throw e
      case Failure(_) => false
    }

    // The state for a state listener (once), and the next part for each kind that takes events; the versions missing
    // from the store, or an event that cannot be read, end the aggregate.
    private def readPart(): Seq[(SubscriptionType, Try[Read])] = {
      val reach = state.map(_._1).orElse(listed)
      val forState = if (stateGiven || !kinds.contains(SubscriptionType.AGGREGATES)) Nil
        else Seq(SubscriptionType.AGGREGATES -> Success(Read(state.toSeq.collect { case (v, root) if v > AggregateVersion.ZERO => stateItem(v, root) })))
      val forEvents = if (eventKinds.isEmpty) {
        finished = true
        Nil
      } else {
        val (part, missing, unreadableAt) = nextPart(reach)
        finished = part.isEmpty || missing.isDefined || unreadableAt.isDefined || reach.exists(next > _)
        eventKinds.map(kind => kind -> Success(Read(part.toSeq.map(read => partItem(kind, read, state.flatMap(_._2))), missing, unreadableAt)))
      }
      stateGiven = true
      forState ++ forEvents
    }

    // From `next`: at most a chunk's events and bytes (F126, F140), and none past `reach`, whose state the parts carry.
    private def nextPart(reach: Option[AggregateVersion]): (Option[Seq[(EventInfo[Any], Int)]], Option[(AggregateVersion, AggregateVersion)],
      Option[(AggregateVersion, Throwable)]) = {
      var result = Option.empty[(Option[Seq[(EventInfo[Any], Int)]], Option[(AggregateVersion, AggregateVersion)], Option[(AggregateVersion, Throwable)])]
      while (result.isEmpty) {
        if (reach.exists(_ < next)) result = Some((None, None, None))
        else {
          val upTo = AggregateVersion((next.asInt.toLong + settings.chunkEvents - 1).min(reach.map(_.asInt.toLong).getOrElse(Int.MaxValue.toLong)).toInt)
          var unreadableAt = Option.empty[(AggregateVersion, Throwable)]
          val read = try storedPart(id, next, upTo, settings.chunkBytes) catch {
            case NonFatal(e) if !Errors.transient(e) =>
              // F82: an event that cannot be read ends the range: those before it are read one at a time and delivered,
              // and the subscription fails at it.
              val (readable, at) = readableBefore(id, next, upTo)
              unreadableAt = Some(at.getOrElse(throw e)) // each one readable alone: the part's failure, not an event's
              readable
          }
          // A part that skips a version (a row its read did not see yet) ends before the hole; the next read starts at it.
          val part = read.zipWithIndex.takeWhile { case ((event, _), i) => event.version.asInt == next.asInt + i }.map(_._1)
          val firstStored = if (unreadableAt.isDefined) part.headOption.map(_._1.version) else read.headOption.map(_._1.version).orElse(storedFrom(id, next))
          if (unreadableAt.isEmpty && firstStored.forall(_ > next)) squashed = eventStore.squashedVersion(id)
          firstStored match {
            case _ if unreadableAt.isEmpty && squashed.exists(_ > next) => next = squashed.get // a squash moved the start since: read from it
            case None => result = Some((None, None, unreadableAt))
            case Some(stored) if stored > next =>
              // CR-6, D92: versions below one that is stored are never committed late (one owner writes them in order),
              // so `next` to `stored - 1` are missing from the store.
              result = Some((None, Some((next, AggregateVersion(stored.asInt - 1))), None))
            case Some(_) if part.isEmpty => () // committed since the part was read: read it again
            case Some(_) =>
              next = part.last._1.version.increment
              result = Some((Some(part), None, unreadableAt))
          }
        }
      }
      result.get
    }

    private def partItem(kind: SubscriptionType, read: Seq[(EventInfo[Any], Int)], root: Option[Any]): ChunkItem = {
      val events = read.map(_._1)
      val carried = if (kind == SubscriptionType.AGGREGATES_WITH_EVENTS) root else None
      item(kind, aggregateType, id, events, carried, squashed.contains(events.head.version)).copy(bytes = read.map(_._2.toLong).sum + sizeOfState(carried))
    }

    private def stateItem(version: AggregateVersion, root: Option[Any]): ChunkItem =
      ChunkItem(SubscriptionType.AGGREGATES, aggregateType, id, from, version, Nil, root, startsSequence = true, bytes = sizeOfState(root))

    private def sizeOfState(root: Option[Any]): Long = if (root.isEmpty) 0L else {
      if (stateSize < 0) stateSize = sizeOf(root)
      stateSize
    }
  }

  // An aggregate whose state cannot be restored, as it was read before D97: its versions from `from` on, whole, and the
  // versions missing from the store. A state listener gets the state at `version` (read when not given) as a whole
  // state, which needs nothing before it; its subscription, and that of the events listener with states, fail where the
  // state cannot be restored.
  private def readItems(aggregateType: AggregateType, id: AggregateId, kind: SubscriptionType, from: AggregateVersion,
                        squashedUpTo: Option[AggregateVersion], version: Option[AggregateVersion]): Read =
    if (kind == SubscriptionType.AGGREGATES) {
      val current = version.orElse(eventStore.aggregatesOf(Seq(aggregateType), AggregateId(id.asLong - 1), 1).find(_.aggregateId == id).map(_.version))
      Read(current.toSeq.map { v =>
        val root = Option(sources(aggregateType).stateAt(id, Some(v)))
        ChunkItem(kind, aggregateType, id, from, v, Nil, root, startsSequence = true, bytes = sizeOf(root))
      })
    } else {
      // In parts of at most a chunk's events and bytes (F126, F140), one item each. Nothing is stored below the squash
      // point: the range starts at it, and goes on from it when a squash since then left a part empty.
      var parts = Vector[ChunkItem]()
      var squashed = squashedUpTo
      var next = squashed.filter(_ > from).getOrElse(from)
      var missing = Option.empty[(AggregateVersion, AggregateVersion)]
      var unreadableAt = Option.empty[(AggregateVersion, Throwable)]
      var more = true
      while (more) {
        val upTo = AggregateVersion((next.asInt.toLong + settings.chunkEvents - 1).min(Int.MaxValue).toInt)
        val read = try storedPart(id, next, upTo, settings.chunkBytes) catch {
          case NonFatal(e) if !Errors.transient(e) =>
            // F82: an event that cannot be read ends the range: those before it are read one at a time and delivered,
            // and the subscription fails at it.
            val (readable, at) = readableBefore(id, next, upTo)
            unreadableAt = Some(at.getOrElse(throw e)) // each one readable alone: the part's failure, not an event's
            readable
        }
        // A part that skips a version (a row its read did not see yet) ends before the hole; the next read starts at it.
        val part = read.zipWithIndex.takeWhile { case ((event, _), i) => event.version.asInt == next.asInt + i }.map(_._1)
        val firstStored = if (unreadableAt.isDefined) part.headOption.map(_._1.version) else read.headOption.map(_._1.version).orElse(storedFrom(id, next))
        if (unreadableAt.isEmpty && firstStored.forall(_ > next)) squashed = eventStore.squashedVersion(id)
        firstStored match {
          case _ if unreadableAt.isEmpty && squashed.exists(_ > next) => next = squashed.get // a squash moved the start since: read from it
          case None => more = false
          case Some(stored) if stored > next =>
            // CR-6, D92: versions below one that is stored are never committed late (one owner writes them in order),
            // so `next` to `stored - 1` are missing from the store.
            missing = Some((next, AggregateVersion(stored.asInt - 1)))
            more = false
          case Some(_) if part.isEmpty => () // committed since the part was read: read it again
          case Some(_) =>
            val events = part.map(_._1)
            parts :+= item(kind, aggregateType, id, events, None, squashed.contains(events.head.version)).copy(bytes = part.map(_._2.toLong).sum)
            next = events.last.version.increment
            // Past the version the aggregate was listed at, nothing more is read (one query an aggregate, not
            // three): what was committed since comes from the reconciliation, or live after it.
            more = unreadableAt.isEmpty && !version.exists(next > _)
        }
      }
      // Every part carries the state after the last, restored once, as an owner's re-published parts do.
      val delivered = if (kind == SubscriptionType.AGGREGATES_WITH_EVENTS && parts.nonEmpty) {
        val state = Option(sources(aggregateType).stateAt(id, Some(parts.last.last)))
        val size = sizeOf(state)
        parts.map(part => part.copy(aggregateRoot = state, bytes = part.bytes + size))
      } else parts
      Read(delivered, missing, unreadableAt)
    }

  private def storedPart(id: AggregateId, from: AggregateVersion, upTo: AggregateVersion, bytes: Long): Seq[(EventInfo[Any], Int)] =
    Errors.contained(eventStore.readPart[Any](id, from, upTo, bytes)) // F375: deeply nested JSON

  // F82: the events from `from` to `upTo` read one at a time, up to the first that cannot be read (with why), or to the
  // first not stored.
  private def readableBefore(id: AggregateId, from: AggregateVersion, upTo: AggregateVersion): (Seq[(EventInfo[Any], Int)], Option[(AggregateVersion, Throwable)]) = {
    var readable = Vector[(EventInfo[Any], Int)]()
    var at = from
    var failed = Option.empty[(AggregateVersion, Throwable)]
    var more = true
    while (more && at.asInt <= upTo.asInt) {
      Try(storedPart(id, at, at, Long.MaxValue)) match {
        case Success(one) if one.nonEmpty =>
          readable ++= one
          at = at.increment
        case Success(_) => more = false
        case Failure(e) if Errors.transient(e) => throw e
        case Failure(e) =>
          failed = Some((at, e))
          more = false
      }
    }
    (readable, failed)
  }

  // CR-6: the first version of the aggregate stored from `from` on, when the part read from it was empty: a gap longer
  // than a part, or missing versions at the end (then the stored version, past which nothing is).
  private def storedFrom(id: AggregateId, from: AggregateVersion): Option[AggregateVersion] =
    eventStore.storedVersion(id).map(_._1).filter(_ >= from).map { stored =>
      storedPart(id, from, stored, 1L).headOption.map(_._1.version).getOrElse(stored.increment)
    }

  // CR-6: the versions `start` to `end` of the aggregate cannot be delivered: the subscription fails there (D20a), with a
  // "versions from" error that `SkipFailedVersion(pastMissing = true)` moves past; recorded, one warning per aggregate.
  private def missingItem(kind: SubscriptionType, aggregateType: AggregateType, id: AggregateId, start: AggregateVersion, end: AggregateVersion,
                          error: String): ChunkItem = {
    recordSeen(aggregateType, id, build => RestoreFailureSeen(id, aggregateType, build, start.asInt, None, id, "missing versions", error))
    ChunkItem(kind, aggregateType, id, start, end, Nil, None, unreadable = Some(error))
  }

  // CR-6: how often each gap was filled; one asked for again and again without the projection's version moving fails.
  private val fills = mutable.Map[(AggregateId, AggregateVersion), Int]()

  // Missing versions are read by version and sent before anything else. CR-6: a gap asked for more often than chunks can
  // be in flight with it, without moving on, ends as a failure, so no fill is repeated for ever; versions missing from
  // the store end so at the first read.
  private def fill(gaps: Seq[(AggregateType, AggregateId, AggregateVersion)]): Unit = if (gaps.nonEmpty) {
    gapsFilled += gaps.size
    gaps.distinct.reverseIterator.foreach { case (aggregateType, id, from) =>
      val asked = fills.getOrElse((id, from), 0) + 1
      fills((id, from)) = asked
      if (asked > settings.chunksInFlight + 2) work.prepend(new Once(() => plan.kindsOf(aggregateType).map(kind => missingItem(kind, aggregateType, id, from, from,
        MissingVersions.Prefix + from.asInt + " were asked for " + asked + " times in this build without arriving"))))
      else work.prepend(new GapFill(aggregateType, id, from))
    }
  }

  // Items in chunks of at most `chunkEvents` events and `chunkBytes` of events and states (F126, F140, B1), each with the
  // position reached once it is applied. An item fits a chunk (parts are cut so), except one with an event or a state
  // larger than its bytes, which goes alone.
  private def chunked(items: Seq[(ChunkItem, Long)], reached: Long): Seq[(ApplyChunk, Long)] = {
    val chunks = Vector.newBuilder[(ApplyChunk, Long)]
    var current = Vector[(ChunkItem, Long)]()
    var events = 0
    var bytes = 0L
    def endChunk(): Unit = if (current.nonEmpty) {
      chunkIds += 1
      chunks += ApplyChunk(chunkIds, current.map(_._1)) -> current.map(_._2).max
      current = Vector.empty
      events = 0
      bytes = 0L
    }
    items.foreach { case (item, at) =>
      val itemEvents = math.max(item.events.size, 1)
      if (events + itemEvents > settings.chunkEvents || bytes + item.bytes > settings.chunkBytes) endChunk()
      if (item.bytes > settings.chunkBytes) log.info("Building " + subscriberName + ": " + item.aggregateType.simpleName + " " + item.aggregateId.asLong +
        " takes about " + item.bytes / 1024 + " KB, more than a chunk may (chunkBytes); it goes alone")
      current :+= item -> at
      events += itemEvents
      bytes += item.bytes
    }
    endChunk()
    val result = chunks.result()
    // The last chunk of a page reaches the page's end, also when the page's last aggregates gave no items.
    if (result.isEmpty) result else result.init :+ (result.last._1 -> math.max(result.last._2, reached))
  }

  private def save(reached: BuildPosition): Unit =
    try positions.save(reached) catch {
      case NonFatal(e) => log.warning("Building " + subscriberName + " could not save its position " + reached + "; a restart repeats more: " + Errors.describe(e))
    }
}
