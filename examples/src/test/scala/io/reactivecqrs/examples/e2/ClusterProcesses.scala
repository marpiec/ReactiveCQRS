package io.reactivecqrs.examples.e2

import io.reactivecqrs.api.{AggregateVersion, SuccessResponse}
import io.reactivecqrs.api.id.{AggregateId, UserId}
import io.reactivecqrs.examples.e1.{AddItem, CartSummary}
import io.reactivecqrs.testkit.{TestCluster, TestDatabase}
import org.apache.pekko.actor.{ActorSystem, AddressFromURIString}
import org.apache.pekko.cluster.{Cluster, MemberStatus}
import org.apache.pekko.pattern.ask
import org.apache.pekko.util.Timeout
import scalikejdbc._

import java.nio.file.{Files, Path}
import scala.concurrent.Await
import scala.concurrent.duration._

/** Run with examples / Test / run / fork := true and examples/Test/runMain ...ClusterProcesses.
  * Three independent JVMs, loopback remoting and one disposable test schema. */
object ClusterProcesses {
  def main(args: Array[String]): Unit = if (args.isEmpty || args.sameElements(Array("loss"))) {
    val loss = args.nonEmpty
    require(!Seq("url", "user", "password", "schema").exists(k => sys.props.contains("reactivecqrs.test." + k)),
      "Use the default local disposable test database for this check")
    TestDatabase.init()
    val dir = Files.createTempDirectory("cqrs-cluster")
    if (loss) Files.createFile(dir.resolve("loss"))
    println("Node logs in " + dir)
    val children = scala.collection.mutable.ListBuffer.empty[Process]
    try {
      for (i <- 0 to 2) {
        val javaBin = Path.of(sys.props("java.home"), "bin", "java").toString
        val child = new ProcessBuilder(javaBin, "-Xmx512m", "-Dreactivecqrs.test.schema=" + TestDatabase.schema,
          "-cp", sys.props("java.class.path"), getClass.getName.stripSuffix("$"), dir.toString, i.toString)
        children += child.redirectErrorStream(true).redirectOutput(dir.resolve(s"node-$i.log").toFile).start()
      }
      val end = 3.minutes.fromNow
      if (loss) {
        while (!Files.exists(dir.resolve("cart")) && end.hasTimeLeft() && children.forall(_.isAlive)) Thread.sleep(100)
        require(Files.exists(dir.resolve("cart")), "No cart created. See " + dir)
        // Only the seed process owned by this test. Simulate a crash without coordinated shutdown.
        children.head.destroyForcibly().waitFor()
        Files.createFile(dir.resolve("leaving"))
      }
      children.drop(if (loss) 1 else 0).foreach { p =>
        require(p.waitFor(math.max(1L, end.timeLeft.toMillis), java.util.concurrent.TimeUnit.MILLISECONDS) && p.exitValue() == 0,
          "Node failed or timed out. See " + dir)
      }
      println("Both surviving processes observed the final version after the oldest left.")
    } finally children.filter(_.isAlive).foreach(_.destroyForcibly())
  } else {
    val dir = Path.of(args(0))
    val index = args(1).toInt
    def waitFor(check: => Boolean): Unit = {
      val end = 90.seconds.fromNow
      while (!check) { require(end.hasTimeLeft(), "Node " + index + " timed out"); Thread.sleep(100) }
    }
    def signal(key: String, value: String = "ok"): Unit = {
      val temp = Files.writeString(dir.resolve(key + ".tmp"), value)
      Files.move(temp, dir.resolve(key))
    }
    def read(key: String): String = {
      waitFor(Files.exists(dir.resolve(key)))
      Files.readString(dir.resolve(key))
    }
    TestDatabase.init()
    val system = ActorSystem("shop", TestCluster.config())
    implicit val timeout: Timeout = Timeout(60.seconds)
    try {
      val cluster = Cluster(system)
      if (index == 0) {
        cluster.join(cluster.selfAddress)
        waitFor(cluster.selfMember.status == MemberStatus.Up)
        signal("seed", cluster.selfAddress.toString)
      } else cluster.join(AddressFromURIString(read("seed")))
      waitFor(cluster.state.members.count(_.status == MemberStatus.Up) == 3)
      val node = ClusterSetup.startNode(system)
      signal("ready" + index)
      (0 to 2).foreach(i => read("ready" + i))
      if (index == 1) {
        val (id, value) = ClusterSetup.fillCart(node, UserId(1), "handover")
        require(value.contains(CartSummary("handover", 1, 2)))
        signal("cart", id.asLong.toString)
      }
      val cart = AggregateId(read("cart").toLong)
      if (index == 0) {
        if (!Files.exists(dir.resolve("loss"))) {
          cluster.leave(cluster.selfAddress)
          signal("leaving")
        }
        Await.ready(system.whenTerminated, 90.seconds)
      } else {
        read("leaving")
        if (index == 2) {
          val result = Await.result(node.carts ? AddItem(UserId(1), cart, AggregateVersion(2), "pears"), timeout.duration)
          require(result == SuccessResponse(cart, AggregateVersion(3)))
          signal("added")
        }
        read("added")
        waitFor(cluster.state.members.size == 2)
        // The example query waits two seconds. A new outbox singleton first polls after ten.
        // No subsequent command may repair the missing final delivery.
        waitFor(ClusterSetup.summary(node, cart, AggregateVersion(3)).contains(CartSummary("handover", 2, 3)))
        waitFor(DB.readOnly { implicit s =>
          sql"SELECT NOT EXISTS(SELECT 1 FROM events_to_publish)".map(_.boolean(1)).single().get
        })
        signal("verified" + index)
        read("verified" + (3 - index))
      }
    } finally Await.ready(system.terminate(), 30.seconds)
  }
}
