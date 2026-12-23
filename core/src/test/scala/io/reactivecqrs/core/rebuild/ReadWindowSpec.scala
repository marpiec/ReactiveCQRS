package io.reactivecqrs.core.rebuild

import io.reactivecqrs.core.rebuild.ProjectionBuilder.ReadWindow
import io.reactivecqrs.testkit.CommonSpec

class ReadWindowSpec extends CommonSpec {
  Feature("Outstanding bulk reads during startup") {
    def windows(readers: Int, serial: Boolean, ramp: Boolean): Seq[Int] = {
      val window = new ReadWindow(readers, serial, ramp)
      window.size +: Seq(0, 1, 0, 1000, 3, 5).map { count =>
        window.completedPage(count)
        window.size
      }
    }

    Scenario("empty pages do not accelerate startup and a short page makes progress") {
      windows(4, false, true) mustBe Seq(1, 1, 2, 2, 32, 32, 32)
      windows(5, true, true) mustBe Seq(1, 1, 2, 2, 4, 40, 40)
    }

    Scenario("default lookahead, serial first page and single-reader builds retain their limits") {
      windows(4, false, false) mustBe Seq.fill(7)(32)
      windows(4, true, false) mustBe Seq(1, 1, 32, 32, 32, 32, 32)
      windows(1, false, true) mustBe Seq.fill(7)(1)
    }
  }
}
