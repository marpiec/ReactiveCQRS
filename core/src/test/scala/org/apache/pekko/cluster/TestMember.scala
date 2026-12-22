package org.apache.pekko.cluster

import org.apache.pekko.actor.Address
import org.apache.pekko.util.Version

/** A member of a cluster that does not run, which only Pekko's own package can make. */
object TestMember {
  def apply(port: Int): Member =
    Member(UniqueAddress(Address("pekko", "members", "10.0.0.1", port), port.toLong), Set("dc-default"), Version.Zero)
}
