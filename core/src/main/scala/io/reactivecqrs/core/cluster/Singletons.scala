package io.reactivecqrs.core.cluster

import org.apache.pekko.actor.{ActorPath, ActorRef, ActorSystem, PoisonPill, Props}
import org.apache.pekko.cluster.Cluster
import org.apache.pekko.cluster.singleton.{ClusterSingletonManager, ClusterSingletonManagerSettings, ClusterSingletonProxy, ClusterSingletonProxySettings}

/**
  * Actors that must run once in the cluster (D46, D53): the managed projections' supervisors, the outbox poller, the
  * squash scheduler, each saga runner, and any subscriber whose effects must happen once. Every node starts each under
  * the same name; it runs on the oldest node and moves once when that node leaves (D66), stopped there with
  * `terminationMessage` before it starts on the next. The `ActorRef` returned is a proxy on this node: it forwards to
  * wherever the singleton runs, with the sender kept, and holds messages while it moves (up to its buffer). An actor
  * system that is not a cluster runs the actor itself under `name`.
  *
  * Nodes for them (A2): with `pekko.cluster.singleton.role` set, the same on every node, they run on the oldest node that
  * has that role in `pekko.cluster.roles`, and the other nodes, which take the commands, start only the proxies. Two nodes
  * need the role at least, or a node that leaves has none to hand them to.
  */
object Singletons {

  /** Starts the singleton `name` on this node (to run wherever the oldest node is), and returns this node's proxy to it. */
  def start(system: ActorSystem, name: String, props: Props, terminationMessage: Any = PoisonPill): ActorRef =
    if (isCluster(system)) {
      val settings = ClusterSingletonManagerSettings(system)
      val proxied = ClusterSingletonProxySettings(system)
      if (settings.role.forall(Cluster(system).selfRoles.contains)) system.actorOf(ClusterSingletonManager.props(props, terminationMessage, settings), name)
      // The proxy looks among the nodes the singleton runs on, so one setting is enough.
      system.actorOf(ClusterSingletonProxy.props("/user/" + name, settings.role.fold(proxied)(proxied.withRole)), name + "-proxy")
    } else system.actorOf(props, name)

  /** Stops what `start` started on this node: in a cluster its manager, with the singleton when it runs here, and its
    * proxy; otherwise the actor. Stopping the proxy alone would leave the singleton running (found by the suites run
    * on a cluster of one). Another node's manager takes the singleton over only when this node leaves the cluster. */
  def stop(system: ActorSystem, started: ActorRef): Unit = {
    if (isCluster(system) && started.path.name.endsWith("-proxy")) {
      system.actorSelection("/user/" + started.path.name.stripSuffix("-proxy")) ! PoisonPill
    }
    system.stop(started)
  }

  /** The name an actor was started under: a singleton's (inside its manager every one is called the same), and a proxy's
    * without its suffix. */
  def nameOf(actor: ActorPath): String = (if (actor.name == ManagedName) actor.parent else actor).name.stripSuffix("-proxy")

  private val ManagedName = "singleton" // pekko.cluster.singleton.singleton-name

  /** Whether the actor system is a cluster (`pekko.actor.provider = cluster`). */
  def isCluster(system: ActorSystem): Boolean = system.settings.ProviderClass == "org.apache.pekko.cluster.ClusterActorRefProvider"
}
