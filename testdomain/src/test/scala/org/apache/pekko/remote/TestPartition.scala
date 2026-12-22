package org.apache.pekko.remote

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.cluster.Cluster
import org.apache.pekko.remote.transport.ThrottlerTransportAdapter.{Blackhole, Direction, SetThrottle, Unthrottled}

import scala.concurrent.Await
import scala.concurrent.duration._

/** A lost network between nodes of a test's cluster (C10), as Pekko's own tests make one: what either sends the other is
  * dropped. It needs `TestPartition.possible` in the nodes' configuration, and Pekko's internals, so it is in its package. */
object TestPartition {

  val possible: String = "pekko.remote.artery.advanced.test-mode = on"

  def cut(a: ActorSystem, b: ActorSystem): Unit = set(a, b, cut = true)
  def heal(a: ActorSystem, b: ActorSystem): Unit = set(a, b, cut = false)

  private def set(a: ActorSystem, b: ActorSystem, cut: Boolean): Unit = for ((from, to) <- Seq(a -> b, b -> a)) {
    val mode = if (cut) Blackhole else Unthrottled
    Await.result(RARP(from).provider.transport.managementCommand(SetThrottle(Cluster(to).selfAddress, Direction.Both, mode)), 10.seconds)
  }
}
