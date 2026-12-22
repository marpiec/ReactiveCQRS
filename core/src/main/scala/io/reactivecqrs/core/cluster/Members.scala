package io.reactivecqrs.core.cluster

import java.time.Instant

import io.reactivecqrs.api.AggregateContext
import org.apache.pekko.actor.{Actor, ActorRef, ActorSystem, Address, ExtendedActorSystem, Extension, ExtensionId, ExtensionIdProvider, Props}
import org.apache.pekko.cluster.{Cluster, ClusterEvent, Member, MemberStatus, UniqueAddress}
import org.apache.pekko.util.Version

/**
  * What this node knows of the cluster's members, from cluster events (M5).
  *
  * The lowest app-version (`pekko.cluster.app-version`) among them (D67), kept in the aggregate contexts of this node's
  * command buses, whose owners persist an event class of `writtenFrom` only once every member runs its version. None when
  * the system is not a cluster, or when no member set an app-version (all at Pekko's 0.0.0): then every class is written.
  * Pekko's 0.0.0 while the node knows no member yet, before it joins, so it writes nothing new before it knows who else
  * runs (F138). A member that is leaving still counts: the singletons run on the oldest node, which leaves last.
  *
  * Whether the node is `alone`: not a cluster, or the cluster's only member. While it knows no member it is not: the
  * owners of `Local` aggregates then read the store before they answer (F131).
  */
class Members(system: ExtendedActorSystem) extends Extension {

  private val inCluster = Singletons.isCluster(system)
  private var contexts = Vector[AggregateContext[_]]()
  @volatile private var oldest: Option[Version] = if (inCluster) Some(Version.Zero) else None
  @volatile private var count: Int = if (inCluster) 0 else 1
  @volatile private var lost: Option[Instant] = None
  @volatile private var present: Vector[Members.Node] = Vector.empty
  @volatile private var gone: Map[String, Instant] = Map.empty
  private var joins = Map[String, Instant]() // when a node joined that has taken no lost one's place yet; the listener's
  private var unreachable = Map[String, Instant]() // since when; the listener's

  if (inCluster) system.systemActorOf(Props(new Members.Listener(this)), "reactivecqrs-members")

  /** The lowest app-version among the members; see the class's description. */
  def oldestAppVersion: Option[Version] = oldest

  /** Whether a member runs an older app-version than this node (a rolling upgrade is under way, D65), or the node knows
    * no member yet; false outside a cluster and when no member set an app-version. */
  def olderVersionsRun: Boolean = oldest.exists(_.compareTo(Cluster(system).selfMember.appVersion) < 0)

  /** Whether this node is the cluster's only member (always, outside a cluster). */
  def alone: Boolean = count == 1

  /** When a member was last removed without having left (it crashed, or was downed as unreachable), as this node saw it:
    * what it had stored and was delivering then waits in the outbox (A5). */
  def lastLost: Option[Instant] = lost

  /** The members this node knows, the oldest first, with their app-versions; this node alone outside a cluster and before
    * it knows any. */
  def nodes: Seq[Members.Node] = if (inCluster && present.nonEmpty) present else Vector(Members.Node(self, "", system.provider.getDefaultAddress))

  /** The nodes that were removed without having left, by `host:port`, and when: until one joins again under that address,
    * or another joins in its place. A node that left as it should is not among them. */
  def lostNodes: Map[String, Instant] = gone

  /** This node's `host:port`, or `this node` when the system is not a cluster. */
  val self: String = if (inCluster) Members.name(Cluster(system).selfAddress) else "this node"

  /** The node an actor runs on, as `nodes` names it. */
  def nameOf(actor: ActorRef): String = if (actor.path.address.hasLocalScope) self else Members.name(actor.path.address)

  // F380: a node that joined since this one could not be reached took its place already.
  private[cluster] def memberLost(address: Address): Unit = {
    val (name, now) = (Members.name(address), Instant.now)
    lost = Some(now)
    joins -= name
    joins.filter(_._2.isAfter(unreachable.getOrElse(name, now))).minByOption(_._2) match {
      case Some((replacement, _)) => joins -= replacement
      case None => gone += name -> now
    }
    unreachable -= name
  }

  /** F397: a node that left as it should: when it was out of reach says nothing of the one that comes at its address. */
  private[cluster] def memberLeft(address: Address): Unit = unreachable -= Members.name(address)

  private[cluster] def memberReachable(address: Address, reachable: Boolean): Unit =
    if (reachable) unreachable -= Members.name(address)
    else if (!unreachable.contains(Members.name(address))) unreachable += Members.name(address) -> Instant.now

  /** Keeps `context`'s view of the lowest app-version current (a command bus registers its context). */
  def track(context: AggregateContext[_]): Unit = synchronized {
    contexts :+= context
    context.oldestAppVersion = oldest
  }

  private[cluster] def nodesChanged(members: Seq[Member]): Unit = {
    val now = members.sorted(Member.ageOrdering).map(m =>
      Members.Node(Members.name(m.address), if (m.appVersion == Version.Zero) "" else m.appVersion.toString, m.address)).toVector
    val joined = now.map(_.name).filterNot(present.map(_.name).contains)
    val left = Members.replaced(gone, joined)
    val replacing = gone.size - left.size
    joins = joins.filter { case (name, _) => now.exists(_.name == name) } ++
      joined.filterNot(gone.contains).drop(replacing - joined.count(gone.contains)).map(_ -> Instant.now)
    gone = left
    present = now
    membersChanged(members.map(_.appVersion))
  }

  private[cluster] def membersChanged(versions: Seq[Version]): Unit = synchronized {
    count = versions.size
    oldest =
      if (versions.isEmpty) Some(Version.Zero)
      else if (versions.forall(_ == Version.Zero)) None
      else Some(versions.reduce((a, b) => if (a.compareTo(b) <= 0) a else b))
    contexts.foreach(_.oldestAppVersion = oldest)
  }
}

/** `Members(system)`: the node's view of the members. */
object Members extends ExtensionId[Members] with ExtensionIdProvider {
  override def createExtension(system: ExtendedActorSystem): Members = new Members(system)
  override def lookup: Members.type = Members
  override def get(system: ActorSystem): Members = super.get(system)

  /** A member: its `host:port`, its app-version (empty when it set none), and its address. */
  case class Node(name: String, version: String, address: Address)

  // The lost nodes left once the `joined` ones joined: each takes the place of the one of its address, or of the longest
  // lost, as an orchestrator starts another node under a new address.
  private[cluster] def replaced(lost: Map[String, Instant], joined: Seq[String]): Map[String, Instant] = {
    val others = lost -- joined
    others -- others.toSeq.sortBy(_._2).map(_._1).take(joined.count(!lost.contains(_)))
  }

  private def name(address: Address): String = address.host.getOrElse(address.system) + address.port.fold("")(":" + _)

  // The members as the events give them: `Cluster.state` may not have taken an event in yet when it arrives here.
  private class Listener(members: Members) extends Actor {
    private val cluster = Cluster(context.system)
    private var known = Map[UniqueAddress, Member]()
    override def preStart(): Unit = cluster.subscribe(self, ClusterEvent.InitialStateAsEvents, classOf[ClusterEvent.MemberEvent], classOf[ClusterEvent.ReachabilityEvent])
    override def postStop(): Unit = cluster.unsubscribe(self)
    override def receive: Receive = {
      case ClusterEvent.MemberRemoved(member, before) =>
        if (before != MemberStatus.Exiting) members.memberLost(member.address) else members.memberLeft(member.address)
        known -= member.uniqueAddress
        members.nodesChanged(known.values.toSeq)
      case ClusterEvent.UnreachableMember(member) => members.memberReachable(member.address, reachable = false)
      case ClusterEvent.ReachableMember(member) => members.memberReachable(member.address, reachable = true)
      case event: ClusterEvent.MemberEvent =>
        known += event.member.uniqueAddress -> event.member
        members.nodesChanged(known.values.toSeq)
    }
  }
}
