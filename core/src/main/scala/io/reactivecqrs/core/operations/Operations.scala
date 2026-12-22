package io.reactivecqrs.core.operations

import java.time.Instant

import io.reactivecqrs.core.cluster.{Members, Singletons}
import io.reactivecqrs.core.delivery.OutboxPollerActor.{GetOutboxStatus, OutboxStatus}
import io.reactivecqrs.core.eventbus.EventsBusActor.{DeliveryStatus, GetDeliveryStatus}
import io.reactivecqrs.core.eventstore.{EventStoreState, RestoreFailureFilter, RestoreFailureSource}
import io.reactivecqrs.core.jobs.OnlineJobState
import io.reactivecqrs.core.jobs.OnlineJobs.{GetOnlineJobsStatus, OnlineJobsStatus}
import io.reactivecqrs.core.operations.Operations._
import io.reactivecqrs.core.projection.{GetProjectionStatus, ProjectionStatus, RebuildTarget}
import io.reactivecqrs.core.rebuild.ProjectionBuilder.{BuildStatus, GetBuildStatus}
import io.reactivecqrs.core.rebuild.ProjectionSupervisor._
import io.reactivecqrs.core.util.{BlockingDispatcher, DatabaseFailure, Errors, MyActorLogging, ReadWatch}
import org.apache.pekko.actor.{Actor, ActorRef, ActorSystem, Props, RootActorPath, Status}
import org.apache.pekko.pattern.{after, ask}
import org.apache.pekko.util.Timeout

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.reflect.ClassTag
import scala.util.Try

/**
  * Where `Operations` looks. Each is asked when `GetProblems` comes; the functions are called then too, so they may name
  * actors the host starts later.
  *
  * @param eventBus this node's event bus
  * @param managed what `Projections.start` returned
  * @param unmanaged the other subscribers that answer `GetProjectionStatus`: projections the host creates itself
  * @param outboxPoller the outbox poller, or its proxy
  * @param onlineJobs the runner of the online jobs, when the host starts one
  * @param eventStore for the aggregates that cannot be restored
  * @param sessions looks up the database sessions that hold locks others wait for
  * @param answerWithin how long an answer is waited for; one that does not come is a problem of its own
  * @param lockWait how long a session must have waited for a lock to be listed
  * @param standstill how long a build may take no step before it is listed
  * @param readTimeout how long a read of the database is waited for before the next question reads again (F398)
  */
case class OperationsSources(eventBus: ActorRef, managed: () => Seq[ActorRef], unmanaged: () => Seq[ActorRef] = () => Nil,
                             outboxPoller: Option[ActorRef] = None, onlineJobs: Option[ActorRef] = None, eventStore: Option[EventStoreState] = None,
                             sessions: DatabaseSessions = DatabaseSessions,
                             answerWithin: FiniteDuration = 5.seconds, lockWait: FiniteDuration = 1.minute, standstill: FiniteDuration = 5.minutes,
                             readTimeout: FiniteDuration = 5.minutes)

/**
  * O2, O5: one answer to what is wrong, for the whole system. Every node starts one, under the same name; any of them
  * answers `GetProblems` for all: it asks the projections, the outbox poller, the online jobs and the store once, and each
  * node's own `Operations` for that node's event bus. What does not answer in time is a problem in the list, so an empty
  * list means that everything answered. Askers that come while it collects get the same answer.
  */
object Operations {
  /** Asks for the `Problems`. */
  case object GetProblems

  /** Starts it on this node; call it on every node, with the same name. */
  def start(system: ActorSystem, sources: OperationsSources, name: String = "reactivecqrs-operations"): ActorRef =
    system.actorOf(Props(new Operations(sources)), name)

  /** From another node's: what is wrong with this node's own. */
  private[core] case object GetNodeProblems
  /** The answer, with the node's name. */
  private[core] case class NodeProblems(node: String, problems: Seq[Problem])

  private case class Collected(result: Try[Problems])

  /** How many aggregates that cannot be restored an answer lists. */
  private val Listed = 100
  private val CauseLength = 400
}

class Operations(sources: OperationsSources) extends Actor with MyActorLogging {
  private implicit val executionContext: ExecutionContext = context.dispatcher
  private implicit val timeout: Timeout = Timeout(sources.answerWithin)
  private val members = Members(context.system)
  private val scheduler = context.system.scheduler
  private val blocking = BlockingDispatcher(context.system)
  private var askers = Vector[ActorRef]()
  private var silentSince = Map[(ProblemCode, String), Instant]()

  private val sessions = new StoreRead("the database's sessions")
  private val restores = new StoreRead("the records of failed restores")
  private val lockHolders = scala.collection.concurrent.TrieMap[String, StoreRead]() // per read model: who keeps its tables

  override def receive: Receive = {
    case GetProblems =>
      askers :+= sender()
      if (askers.size == 1) Try(collect()).fold(Future.failed, identity).onComplete(result => self ! Collected(result))
    case Collected(result) =>
      val answer = result.map(remembered).fold(e => Status.Failure(e), identity)
      askers.foreach(_ ! answer)
      askers = Vector.empty
    case GetNodeProblems =>
      val asker = sender()
      ofThisNode().foreach(problems => asker ! NodeProblems(members.self, problems))
  }

  // Since when a source is silent: the first answer that lacked it.
  private def remembered(answer: Problems): Problems = {
    silentSince = answer.problems.filter(p => p.code == ProblemCode.NoAnswer || p.code == ProblemCode.NodeSilent)
      .map(p => (p.code, p.subject)).map(key => key -> silentSince.getOrElse(key, answer.at)).toMap
    answer.copy(problems = answer.problems.map(p => silentSince.get((p.code, p.subject)).fold(p)(since => p.copy(since = Some(since)))))
  }

  // Called for a message; everything is asked at once, so an answer takes about as long as the slowest source.
  private def collect(): Future[Problems] = {
    val at = Instant.now
    val nodes = members.nodes
    val ofNodes = Future.sequence(nodes.map(ofNode))
    val parts = Future.sequence(
      sources.managed().map(ofManaged(_, at)) ++
        sources.unmanaged().map(ref => ofStatus(Singletons.nameOf(ref.path), inBuild = false, ref ? GetProjectionStatus)) ++
        sources.outboxPoller.map(ref => ofAnswer[OutboxStatus](ref ? GetOutboxStatus, "the outbox poller")(ofOutbox)) ++
        sources.onlineJobs.map(ref => ofAnswer[OnlineJobsStatus](ref ? GetOnlineJobsStatus, "the online jobs")(ofJobs)) :+
        sessions.now(sources.sessions.blocking(sources.lockWait).map(ofSession(_, Instant.now))))
    val unrestored = restores.now(sources.eventStore.toSeq.flatMap(notRestored))
    for (answers <- ofNodes; found <- parts; records <- unrestored) yield {
      val views = nodes.map(n => NodeView(n.name, n.version, answers.exists(_.exists(_.node == n.name))))
      val stopping = ofMembers(views) ++ answers.flatten.flatMap(_.problems) ++ found.flatten
      val listed = stopping.flatMap(_.record).map(_.aggregateId).toSet // what stops a read model is not listed twice
      Problems(at, members.self, views, inOrder(joined(stopping ++ records.filterNot(_.record.exists(r => listed.contains(r.aggregateId))))))
    }
  }

  // ************** Nodes

  // None when it is silent, which `ofMembers` says.
  private def ofNode(node: Members.Node): Future[Option[NodeProblems]] =
    if (node.name == members.self) ofThisNode().map(problems => Some(NodeProblems(node.name, problems)))
    else (context.actorSelection(RootActorPath(node.address) / self.path.elements) ? GetNodeProblems).mapTo[NodeProblems].map(Some(_)).recover { case _ => None }

  // What only the node itself knows: its event bus. Another node that asks waits `answerWithin`, so a bus that does not
  // answer is said before that. What the bus could not deliver is the outbox poller's to say: it knows when it was.
  private def ofThisNode(): Future[Seq[Problem]] = {
    val node = members.self
    ofAnswer[DeliveryStatus](sources.eventBus.ask(GetDeliveryStatus)(Timeout(sources.answerWithin * 3 / 4)), "the event bus of " + node) { delivery =>
      delivery.stopped.map(name => Problem(ProblemCode.SubscriberStopped, name, "it stopped, or never answered; what it did not take waits in the outbox",
        affects = Seq(Affected(name)))) ++
        delivery.behind.toSeq.sortBy(-_._2).map { case (name, records) => Problem(ProblemCode.SubscriberBehind, name,
          "it takes events slower than they come: those of " + records + (if (records == 1) " record wait" else " records wait") + " for it", affects = Seq(Affected(name))) }
    }.map(_.map(_.copy(node = Some(node))))
  }

  private def ofMembers(views: Seq[NodeView]): Seq[Problem] = {
    val versions = views.map(_.version).distinct
    views.filterNot(_.answered).map(n => Problem(ProblemCode.NodeSilent, n.name, "it is a member of the cluster but did not answer", node = Some(n.name))) ++
      members.lostNodes.toSeq.sortBy(_._1).map { case (name, at) =>
        Problem(ProblemCode.NodeLost, name, "it was removed from the cluster without having left: it stopped by a failure or could not be reached", Some(at), node = Some(name))
      } ++
      (if (versions.size < 2) Nil else Seq(Problem(ProblemCode.VersionsDiffer, "cluster", "its nodes run different versions: " +
        views.map(n => n.name + " " + (if (n.version.isEmpty) "none" else n.version)).mkString(", "))))
  }

  // ************** Read models

  private def ofManaged(ref: ActorRef, at: Instant): Future[Seq[Problem]] = {
    val name = Singletons.nameOf(ref.path)
    val asked = (answered[BuildStatus](ref ? GetBuildStatus), answered[Builds](ref ? GetBuilds)) // both now
    for {
      status <- asked._1
      builds <- asked._2
      problems <- (status, builds) match {
        case (Some(s), Some(b)) =>
          val serving = ofStatus(name, inBuild = b.active.isEmpty, ref ? GetProjectionStatus)
          val building = if (b.active.isEmpty || b.building.isEmpty) none else ofStatus(name, inBuild = true, ref ? ToBuildInProgress(GetProjectionStatus))
          val left = ofTables(name, b.notDropped) // asked at once with these, so an answer waits for the slowest only
          for (one <- serving; other <- building; tables <- left) yield ofBuilds(name, b, s, at) ++ one ++ other ++ tables
        case (Some(s), None) if s.retrying.isDefined => Future.successful(s.retrying.toSeq.map(failing(name, s, _, ProblemCode.ReadModelDown, inBuild = false)))
        case _ => Future.successful(Seq(silent(name, Seq(Affected(name)))))
      }
    } yield problems
  }

  private def failing(name: String, status: BuildStatus, why: String, otherwise: ProblemCode, inBuild: Boolean): Problem = {
    val database = status.retryingKind.map(ProblemCode.ofDatabase)
    Problem(database.getOrElse(otherwise), if (database.isDefined) Database else name, why, status.retryingSince, Seq(Affected(name, inBuild)))
  }

  private def ofBuilds(name: String, builds: Builds, status: BuildStatus, at: Instant): Seq[Problem] = {
    val inBuild = builds.building.isDefined
    def problem(code: ProblemCode, cause: String, building: Boolean = true) = Some(Problem(code, name, cause, builds.waitsSince, Seq(Affected(name, building))))
    val retrying = status.retrying.map(failing(name, status, _, ProblemCode.BuildFails, inBuild))
    val waits = builds.waitsFor.flatMap {
      case BuildWait.Turn => None
      case BuildWait.FailedRecords(_, _, _) => None // each is a problem of its own
      case BuildWait.TargetedRebuilds(_, None) => None
      case BuildWait.TargetedRebuilds(_, Some(failure)) =>
        problem(ProblemCode.PartRebuildFails, "the build waits for a part of it that is rebuilt first, which fails: " + failure)
      case BuildWait.Hold(why) => problem(ProblemCode.BuildHeld, "builds are held: " + why).map(_.copy(subject = "builds"))
      case BuildWait.BusConfirmation(nodes) => problem(ProblemCode.BuildWaitsForBus, "the event bus of " + nodes.mkString(", ") + " has not confirmed the build's subscriptions")
        .filter(_ => builds.waitsSince.exists(_.isBefore(at.minusSeconds(30)))) // asked every 10 s; an answer under way is no problem
      case BuildWait.ChangedRegistry => problem(ProblemCode.RegistryChanged, "another process changed the record of its builds: does a second application run on this database?")
      case BuildWait.MissingContext(types) => problem(ProblemCode.BuildLacksContext, "it cannot be built: the application gives no context of " +
        types.map(_.split('.').last).mkString(", "))
    }
    val still = status.lastProgressAt.filter(_ => inBuild && !builds.caughtUp && retrying.isEmpty && builds.waitsFor.isEmpty)
      .filter(_.isBefore(at.minusMillis(sources.standstill.toMillis)))
      .map(last => Problem(ProblemCode.BuildStandsStill, name, "its build has taken no step for " + BlockingSession.lasting(java.time.Duration.between(last, at)) +
        ": a long read, one large record, or a wait in the database", Some(last), Seq(Affected(name, inBuild = true))))
    val work = builds.activeWork.map {
      case ActiveWork.ReplacementRequired(why) => Problem(ProblemCode.ReadModelNeedsRebuild, name, why, affects = Seq(Affected(name)))
      case ActiveWork.CatchingUp(failure, waitsTurn) => Problem(ProblemCode.ReadModelCatchesUp, name, (if (waitsTurn) "it waits for its turn to take" else "it takes") +
        " what changed while a build that was given up was made" + failure.fold("")(f => "; last time " + f), affects = Seq(Affected(name)))
      case ActiveWork.RebuildingPart(target, _, Some(failure), _) => Problem(ProblemCode.PartRebuildFails, name, "rebuilding " + describe(target) + " fails: " + failure, affects = Seq(Affected(name)))
      case ActiveWork.RebuildingPart(target, waiting, None, waitsTurn) => Problem(ProblemCode.ReadModelCatchesUp, name,
        (if (waitsTurn) "it waits for its turn to rebuild " else "it rebuilds ") + describe(target) +
        (if (waiting > 0) ", and " + waiting + " more parts after it" else ""), affects = Seq(Affected(name)))
    }
    retrying.toSeq ++ waits ++ still ++ work
  }

  // Of tables another session's lock keeps, also which session.
  private def ofTables(name: String, left: Seq[NotDropped]): Future[Seq[Problem]] = {
    def locked(of: NotDropped): Boolean = of.why match {
      case StaysBecause.DropFailed(_, kind) => kind.contains(DatabaseFailure.Locked.code)
      case _ => false
    }
    // A problem per table held, its table as the subject: told apart below, never listed.
    val holders = left.filter(locked).flatMap(_.objects) match {
      case Seq() => none
      case tables => lockHolders.getOrElseUpdate(name, new StoreRead("who holds locks")).now(sources.sessions.holding(tables)
        .flatMap(session => session.tables.map(table => Problem(ProblemCode.TablesNotDropped, table, session.text(Instant.now)))))
    }
    holders.map(found => left.map { of =>
      val what = of.objects.mkString(", ") + " (" + size(of.bytes) + ")"
      of.why match {
        case StaysBecause.DropFailed(error, _) =>
          val by = if (locked(of)) found.filter(p => p.code == ProblemCode.TablesNotDropped && of.objects.contains(p.subject)).map(_.cause).distinct else Nil
          Problem(ProblemCode.TablesNotDropped, name, what + " could not be dropped: " + (if (by.isEmpty) error else by.mkString("; ")), Some(of.since))
        case StaysBecause.NotKnownAsIts(why) =>
          Problem(ProblemCode.TablesOfNoOne, name, what + " are named as its tables, but nothing shows that they are: " + why, Some(of.since))
        case StaysBecause.DropIsOff =>
          Problem(ProblemCode.TablesOfNoOne, name, what + " are named as its tables, and dropping such tables is off", Some(of.since))
      }
    })
  }

  private def ofStatus(name: String, inBuild: Boolean, answer: Future[Any]): Future[Seq[Problem]] = {
    val affected = Seq(Affected(name, inBuild))
    answer.map {
      case status: ProjectionStatus =>
        val records = status.failures.map(f => Problem(if (f.missingFromStore) ProblemCode.RecordHasAGap else ProblemCode.RecordFails,
          f.aggregateType.simpleName + " " + f.aggregateId.asLong, f.error, Some(f.since), affected, Some(ProblemRecord(f.aggregateType.typeName, f.aggregateId, Some(f.version)))))
        val more = Some(status.failuresTotal - records.size).filter(_ > 0)
          .map(n => Problem(ProblemCode.MoreRecords, name, s"$n more record${if (n == 1) " fails" else "s fail"}, listed once these are decided", affects = affected))
        val database = status.databaseFailure.map(d => Problem(ProblemCode.ofDatabase(d.kind), Database, d.text + ": " + d.error, Some(d.since), affected))
        records ++ more ++ database
      case _ => Nil // no build is in progress any more
    }.recover { case _ => Seq(silent(name, affected)) }
  }

  // ************** The rest

  private def ofOutbox(status: OutboxStatus): Seq[Problem] = status.unread.toSeq.map { u =>
    Problem(u.kind.fold[ProblemCode](ProblemCode.DatabaseOther)(ProblemCode.ofDatabase), Database,
      "the outbox cannot be read, so events that were not delivered are not published again: " + u.error, Some(u.since))
  } ++ status.gaveUp.headOption.map { oldest =>
    val total = math.max(status.gaveUpTotal, status.gaveUp.size)
    Problem(ProblemCode.EventsUndelivered, "outbox", "events of " + total + (if (total == 1) " record were" else " records were") + " published again and again and not taken, " +
      "the oldest of " + oldest.aggregateType.simpleName + " " + oldest.aggregateId.asLong + "; they are tried again every half an hour", Some(oldest.since))
  }

  private def ofJobs(status: OnlineJobsStatus): Seq[Problem] = status.jobs.flatMap { job =>
    job.state match {
      case OnlineJobState.Failed => Some(Problem(ProblemCode.OnlineJobFailed, job.name, job.detail.getOrElse("it failed"), job.finished))
      case OnlineJobState.Done => job.detail.map(left => Problem(ProblemCode.OnlineJobLeftSome, job.name, left, job.finished))
      case OnlineJobState.Waiting | OnlineJobState.Running => None
    }
  }

  private def ofSession(session: BlockingSession, at: Instant): Problem =
    Problem(ProblemCode.DatabaseLock, "session " + session.pid, session.text(at), session.waitingSince)

  // What stopped a build is said by the build's own failure.
  private def notRestored(store: EventStoreState): Seq[Problem] = {
    val records = Seq(RestoreFailureSource.Owner, RestoreFailureSource.Check)
      .flatMap(source => store.restoreFailures(RestoreFailureFilter(source = Some(source)), Listed + 1)).filter(_.skipped.isEmpty)
      .groupBy(_.aggregateId).values.map(_.head).toSeq.sortBy(_.aggregateId.asLong)
    records.take(Listed).map(r => Problem(ProblemCode.RecordNotRestored, r.aggregateType.simpleName + " " + r.aggregateId.asLong, r.error, Some(r.firstSeen),
      record = Some(ProblemRecord(r.aggregateType.typeName, r.aggregateId, r.version)))) ++
      (if (records.size > Listed) Seq(Problem(ProblemCode.MoreRecords, "records that cannot be restored", "there are more than the " + Listed + " listed")) else Nil)
  }

  private val Database = "database"

  private def silent(what: String, affects: Seq[Affected] = Nil): Problem = Problem(ProblemCode.NoAnswer, what, "it did not answer within " +
    sources.answerWithin.toSeconds + " s: it starts, is busy with a long transaction, or waits for the database", affects = affects)

  private def none: Future[Seq[Problem]] = Future.successful(Nil)

  private def answered[T: ClassTag](answer: Future[Any]): Future[Option[T]] = answer.mapTo[T].map(Some(_)).recover { case _ => None }

  private def ofAnswer[T: ClassTag](answer: Future[Any], what: String)(problems: T => Seq[Problem]): Future[Seq[Problem]] =
    answered[T](answer).map(_.fold(Seq(silent(what)))(problems))

  // A read of the database on the blocking dispatcher. One that outlasts an answer, as when the pool gives no connection
  // for long, goes on; the next question waits for it instead of taking one more thread. F398: at most `readTimeout`, as
  // one on a connection that no longer answers may never end.
  private class StoreRead(what: String) {
    private val watch = new ReadWatch(sources.readTimeout)
    private var last: Future[Seq[Problem]] = none

    def now(problems: => Seq[Problem]): Future[Seq[Problem]] = synchronized {
      watch.start().foreach { case (number, gaveUp) =>
        if (gaveUp) log.error(watch.givenUp("Reading " + what))
        last = Future(problems)(blocking).recover { case e =>
          log.warning("Operations could not read " + what + ": " + Errors.describe(e))
          Seq(DatabaseFailure.of(e).fold(Problem(ProblemCode.NoAnswer, what, "they could not be read: " + Errors.message(e)))(d =>
            Problem(ProblemCode.ofDatabase(d.code), Database, d.text + ": " + Errors.message(e))))
        }
        last.onComplete(_ => ended(number))
      }
      Future.firstCompletedOf(Seq(last, after(sources.answerWithin, scheduler)(Future.successful(Seq(silent(what))))))
    }

    private def ended(number: Int): Unit = synchronized(watch.ended(number): Unit)
  }

  // One read model may fail on a record for another reason than the next, and leave several builds' tables.
  private def joinedByCause(code: ProblemCode): Boolean = code == ProblemCode.RecordFails || code == ProblemCode.TablesNotDropped || code == ProblemCode.TablesOfNoOne

  // One problem of several read models is listed once: a record that stops several, the database that refuses each.
  private def joined(problems: Seq[Problem]): Seq[Problem] = problems.zipWithIndex
    .groupBy { case (p, _) => (p.code, p.subject, p.node, if (joinedByCause(p.code)) p.cause else "") }.toSeq
    .sortBy(_._2.map(_._2).min).map { case (_, same) =>
      val first = same.minBy(_._2)._1
      first.copy(cause = first.cause.replaceAll("\\s+", " ").take(CauseLength), since = same.flatMap(_._1.since).minOption, affects = same.flatMap(_._1.affects).distinct)
    }

  private def inOrder(problems: Seq[Problem]): Seq[Problem] = problems.sortBy(p => (p.severity.order, ProblemCode.all.indexOf(p.code)))

  private def size(bytes: Long): String = if (bytes >= (1L << 30)) s"${bytes >> 30} GB" else if (bytes >= (1L << 20)) s"${bytes >> 20} MB" else s"${bytes >> 10} kB"

  private def describe(target: RebuildTarget): String = target match {
    case RebuildTarget.OneAggregate(id) => "record " + id.asLong
    case RebuildTarget.OneType(aggregateType) => "every " + aggregateType.simpleName
    case RebuildTarget.OneSpace(spaceId) => "organization " + spaceId.asLong
  }
}
