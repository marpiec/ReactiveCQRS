package io.reactivecqrs.core.cluster

import io.mpjsons.{MPJsons, NullPolicy}
import io.reactivecqrs.api.id.{AggregateId, UserId}
import org.scalatest.featurespec.AnyFeatureSpec
import org.scalatest.matchers.must.Matchers

case class Mixed(red: Int, green: Double)
case class Page(number: Int, text: String, ink: Mixed, marks: Map[String, Long], signed: Option[java.time.Instant])
case class Book(id: AggregateId, author: UserId, pages: Vector[Page], price: BigDecimal)
case class Cheap(id: AggregateId, names: List[String], count: Long)
case class Sparse(a: Option[Int], b: Option[Int], c: String, at: Option[java.time.Instant])
case class Dates(day: java.time.LocalDate, at: java.time.ZonedDateTime, flag: Option[Boolean])
case class Nested(inner: Option[Nested])
case class Derived(short: String) { val long: String = short * 50 }

// F329, F331: what is only estimated must not pass what the serializer would then refuse, nor refuse what fits.
class SizeEstimateSpec extends AnyFeatureSpec with Matchers {

  private val json = new MPJsons(true, true, NullPolicy.Omit)
  private def written(value: AnyRef): Int = json.serializeToBytes[Any](value, value.getClass.getName).length

  private def book(pages: Int, text: String) = Book(AggregateId(1), UserId(2), (1 to pages).toVector.map(i =>
    Page(i, text, Mixed(i, i / 3.0), Map("a" -> 1L, "b" -> Long.MaxValue), Some(java.time.Instant.now))), BigDecimal("12.50"))

  Feature("A value's size without serializing it") {

    Scenario("the least is never above the size, and the likely one is near it") {
      Seq(book(1, "x"), book(50, "a line of text"), book(20, "zażółć gęślą jaźń" * 20), book(5, "x" * 20000)).foreach { value =>
        val size = written(value).toLong
        SizeEstimate.atLeast(value, Long.MaxValue) must be <= size
        SizeEstimate.likely(value, Long.MaxValue) must (be >= size / 2 and be <= size * 2)
      }
    }

    Scenario("the most is never below the size, also with characters written in six bytes") {
      Seq(Cheap(AggregateId(Long.MaxValue), Nil, Long.MinValue), Cheap(AggregateId(1), List.fill(100)("\u0001\u0002\"\\\n"), 1),
        Cheap(AggregateId(1), List.fill(30)("żółć€\uD83D\uDE00" * 10), 1)).foreach { value =>
        SizeEstimate.atMost(value, 10000000) must be >= written(value).toLong
      }
      Page(1, "x", Mixed(1, 2.5), Map("k" -> 1L), None) match { case p => SizeEstimate.atMost(p, 1000000) must be >= written(p).toLong }
    }

    Scenario("a value it cannot tell the size of may be of any size") {
      SizeEstimate.atMost(book(1, "x"), 1000) must be > 1000L // a BigDecimal
      SizeEstimate.atMost(Cheap(AggregateId(1), Nil, 1), 1000) must be < 1000L
    }

    Scenario("F381 fields without a value, dates, and fields a class computes are not told smaller or larger than they are") {
      val sparse = List.fill(200)(Sparse(None, None, null, None)) // written as {}
      SizeEstimate.atLeast(sparse, Long.MaxValue) must be <= json.serializeToBytes[List[Sparse]](sparse).length.toLong
      val dates = Dates(java.time.LocalDate.MAX, java.time.ZonedDateTime.now(java.time.ZoneId.of("America/Argentina/ComodRivadavia")), Some(false))
      Seq(dates, Sparse(Some(1), Some(Int.MinValue), "", Some(java.time.Instant.MAX))).foreach { value =>
        SizeEstimate.atMost(value, 10000000) must be >= written(value).toLong
      }
      SizeEstimate.atMost(Derived("x" * 10), 1000) must be > 1000L // more is written than its parameters
    }

    Scenario("F381 a value that is refused when written is measured, not estimated") {
      SizeEstimate.atMost(Cheap(AggregateId(1), List("a\u0000b"), 1), 1000) must be > 1000L
      Seq(Double.NaN, Double.PositiveInfinity).foreach(d => SizeEstimate.atMost(Mixed(1, d), 1000) must be > 1000L)
    }

    Scenario("F395 a value nested deeper than the stack holds has a size that cannot be told, and ends nothing") {
      val deep = (1 to 200000).foldLeft(Nested(None))((inner, _) => Nested(Some(inner)))
      SizeEstimate.atMost(deep, 1000000000) must be > 1000000000L
      SizeEstimate.atLeast(deep, 1000000000) must be < 1000000000L
      SizeEstimate.likely(deep, 1000000000) must be > 0L
    }

    Scenario("it stops once past the size asked about") {
      var read = 0
      val endless = LazyList.continually { read += 1; "x" * 100 }
      SizeEstimate.likely(endless, 10000) must (be > 10000L and be < 11000L)
      read must be < 110
    }
  }
}
