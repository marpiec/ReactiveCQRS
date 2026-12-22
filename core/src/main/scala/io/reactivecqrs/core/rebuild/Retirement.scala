package io.reactivecqrs.core.rebuild

import java.time.Instant

import io.reactivecqrs.core.metrics.ReactiveMetrics
import io.reactivecqrs.core.projection.SubscriptionPosition
import io.reactivecqrs.core.rebuild.ProjectionSupervisor.{NotDropped, StaysBecause}
import io.reactivecqrs.core.rebuild.Retirement._
import io.reactivecqrs.core.util.{DatabaseFailure, Errors, MyActorLogging}
import org.apache.pekko.actor.{Actor, ActorRef}

import scala.util.control.NonFatal

/**
  * Drops what a projection no longer needs: the tables, subscription versions and failures of a retired or abandoned build
  * (F94, F116), and the tables no build records (F353). A child of the projection's supervisor on a thread of its own, so
  * the supervisor, which every query of the projection passes through, never waits for it: the rows of a build can be
  * millions, and a drop waits for a lock (B5, F217). One drop at a time, in the order asked. A build is fenced by its number:
  * the registry refuses to drop the one that serves or is being built. A drop that fails is told to the supervisor, which
  * lists it (`Builds.notDropped`), and done again every `retryAfter`; one that a stop interrupts is done at the next start.
  */
private[rebuild] class Retirement(spec: ProjectionSpec, settings: ProjectionsSettings, supervisor: ActorRef) extends Actor with MyActorLogging {

  private val registry = settings.registry
  private var orphansDue = false // a look for them is scheduled

  override def receive: Receive = {
    case DropBuild(retired, since, after) => dropBuild(retired, since, after)
    case DropOrphans =>
      orphansDue = false
      dropOrphans()
  }

  // A retired build's tables, subscription versions and failures go (F94). Its versions and failures first: a stop between
  // the two leaves the build in the registry, which is dropped at the next start (F116). The versions go a page per
  // message, so a stop (the projection moving to another node) waits for one page, not for millions of rows.
  private def dropBuild(retired: BuildRecord, since: Instant, after: Option[SubscriptionPosition]): Unit =
    try {
      if (after.isEmpty && registry.projection(spec.name).exists(p => (p.active ++ p.building).exists(_.number == retired.number)))
        throw new IllegalStateException("build " + retired.number + " serves or is being built")
      settings.subscriptionsState.clearVersions(retired.subscriber, after, PageSize) match {
        case Some(reached) => self ! DropBuild(retired, since, Some(reached))
        case None =>
          settings.subscriptionsState.clearSubscriptionsInfo(retired.subscriber)
          settings.eventStore.clearBuildRestoreFailures(spec.name, retired.number) // CR-4
          registry.drop(spec.name, retired.number)
          ReactiveMetrics(context.system).metrics.time("reactivecqrs.build.retired", Map("projection" -> spec.name),
            java.time.Duration.between(since, Instant.now).toNanos)
          log.info("Projection " + spec.name + ": build " + retired.number + " is dropped")
          supervisor ! Dropped(retired.number)
      }
    } catch {
      case NonFatal(e) =>
        log.error(e, "Projection " + spec.name + ": build " + retired.number + " could not be dropped; its tables stay, and it tries again in " +
          settings.dropRetryAfter + " (something that depends on a table of its own, or holds a lock on one, keeps it from that)")
        val objects = tried(registry.objectNames(spec.name, retired.number), Seq.empty)
        supervisor ! CouldNotDrop(NotDropped(Some(retired.number), objects, sizeOf(objects), StaysBecause.DropFailed(Errors.describe(e),
          DatabaseFailure.of(e).map(_.code)), since))
        again(DropBuild(retired, since, after))
    }

  // F353: the tables and sequences named after the projection's stores that no build records are dropped: at the start,
  // once the serving instance made its stores (so their names are recorded), and after each build dropped. Each group of
  // one suffix needs a proof that it was this projection's, as the names alone may be another's:
  // - a build's suffix (a build the registry forgot): the subscription versions stored under that build's subscriber, or
  //   tables without rows;
  // - no suffix (0.12's names, where the projection was built anew instead of adopted): a trace of 0.12, its recorded
  //   version or the subscriptions of its class.
  // The subscriber's rows go with the tables: left behind, they would make a later build of the same suffix skip every
  // aggregate they name. A group without proof stays, and is named in the log and the status.
  private def dropOrphans(): Unit = try {
    val orphans = registry.orphans(spec.name)
    var left = Vector[NotDropped]()
    def stays(group: Seq[Orphan], why: StaysBecause): Unit = {
      val names = group.map(_.objectName)
      left :+= NotDropped(None, names, sizeOf(names), why, Instant.now)
    }
    if (orphans.nonEmpty && !settings.dropOrphans) {
      log.warning("Projection " + spec.name + ": no build records " + orphans.map(_.objectName).mkString(", ") +
        ", named after its stores; they stay, as dropOrphans is off")
      stays(orphans, StaysBecause.DropIsOff)
    } else if (orphans.nonEmpty) {
      lazy val legacy = registry.legacyVersions().projections.contains(spec.name) || settings.subscriptionsState.hasSubscriptions(spec.legacySubscriber)
      orphans.groupBy(_.suffix).toSeq.sortBy(_._1).foreach { case (suffix, group) =>
        val subscriber = if (suffix.isEmpty) spec.legacySubscriber else ProjectionRegistry.subscriber(spec.name, suffix)
        val names = group.map(_.objectName).mkString(", ")
        val proof = if (suffix.isEmpty) legacy else settings.subscriptionsState.hasSubscriptions(subscriber) || group.forall(_.empty)
        if (!proof) {
          val why = if (suffix.isEmpty) "0.12 left no trace of the projection" else "they hold rows, and no subscriptions of " + subscriber + " are stored"
          log.warning("Projection " + spec.name + ": no build records " + names + ", named after its stores; they stay, as nothing shows they " +
            "were its own (" + why + "). Drop them by hand if they are not another's")
          stays(group, StaysBecause.NotKnownAsIts(why))
        } else {
          val failed = group.flatMap(orphan => try {
            if (registry.dropOrphan(orphan)) {
              log.warning("Projection " + spec.name + " dropped the " + (if (orphan.sequence) "sequence " else "table ") + orphan.objectName +
                ", named after its stores, which no build records (F353): " + (if (suffix.isEmpty) "0.12's" else "left by a build the registry does not have"))
              None
            } else Some(orphan -> None) // a build recorded it meanwhile
          } catch {
            case NonFatal(e) =>
              log.error("Projection " + spec.name + " could not drop " + orphan.objectName + ", which no build records (F353): " +
                Errors.describe(e) + "; it tries again in " + settings.dropRetryAfter)
              Some(orphan -> Some(e))
          })
          failed.collect { case (orphan, Some(e)) => stays(Seq(orphan), StaysBecause.DropFailed(Errors.describe(e), DatabaseFailure.of(e).map(_.code))) }
          // Never the versions of a build that took the name meanwhile: a new build may begin while this runs.
          if (failed.isEmpty) settings.subscriptionsState.clearForgottenSubscriptions(subscriber)
        }
      }
      if (left.exists(_.why.isInstanceOf[StaysBecause.DropFailed])) lookAgain()
    }
    supervisor ! OrphansLeft(left)
  } catch {
    case NonFatal(e) =>
      log.error(e, "Projection " + spec.name + " could not look for the tables no build records; it looks again in " + settings.dropRetryAfter)
      lookAgain()
  }

  private def lookAgain(): Unit = if (!orphansDue) {
    orphansDue = true
    again(DropOrphans)
  }

  private def again(message: Any): Unit = context.system.scheduler.scheduleOnce(settings.dropRetryAfter, self, message)(context.dispatcher)

  private def sizeOf(objects: Seq[String]): Long = tried(registry.sizeOf(objects), 0L)

  private def tried[T](read: => T, otherwise: T): T = try read catch { case NonFatal(_) => otherwise }
}

private[rebuild] object Retirement {
  /** How many of a build's subscription versions go in one transaction (F217). */
  val PageSize = 10000
  /** Drops a build that neither serves nor is being built; `since`: when it was retired; `after`: how far its subscription
    * versions are gone. */
  case class DropBuild(retired: BuildRecord, since: Instant, after: Option[SubscriptionPosition] = None)
  /** Drops the tables no build records. */
  case object DropOrphans
  case class Dropped(build: Int)
  case class CouldNotDrop(what: NotDropped)
  case class OrphansLeft(left: Seq[NotDropped])
}
