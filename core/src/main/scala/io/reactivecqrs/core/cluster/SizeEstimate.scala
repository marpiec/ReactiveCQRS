package io.reactivecqrs.core.cluster

import io.reactivecqrs.api.AggregateVersion
import io.reactivecqrs.api.id.{AggregateId, SpaceId}

/**
  * About how large a value is as JSON, without writing it: the characters of its strings, its field names, and a few bytes
  * for anything else (F329, F331). It reads the value as mpjsons writes it, a case class by its fields, and stops once
  * past `stopAt`, so a very large value costs no more than one of that size. It is a guess: what must be exact is measured
  * (`MessageSize.of`), and the cluster serializer refuses a message over the limit in any case. A value nested deeper than
  * `MaxDepth` is not followed further, as its size cannot be told without a stack as deep (F395).
  */
private[core] object SizeEstimate {

  /** A likely size: every character one byte. More than `stopAt` once past it. */
  def likely(value: Any, stopAt: Long): Long = new Walk(stopAt, perCharacter = 1, perNumber = 8, perObject = 2, perName = 4, unknown = 32, most = false).size(value)

  /** A size it does not reach, or more than `stopAt` when it may, or when it holds a value whose size cannot be told or
    * that may not be written at all. */
  def atMost(value: Any, stopAt: Long): Long = // a control character is written in six bytes, and a class may be named with its value
    new Walk(stopAt, perCharacter = 6, perNumber = 32, perObject = 64, perName = 8, unknown = stopAt + 1, most = true).size(value)

  /** A size it has at least: its strings' characters. */
  def atLeast(value: Any, stopAt: Long): Long =
    new Walk(stopAt, perCharacter = 1, perNumber = 1, perObject = 1, perName = 0, unknown = 1, most = false, perNone = 0).size(value)

  private val MaxDepth = 500

  // How many fields a class has: a case class with more than its parameters (a `val` in its body, or of a trait) has them
  // written too.
  private val fields = new ClassValue[Integer] {
    override def computeValue(c: Class[_]): Integer =
      Iterator.iterate[Class[_]](c)(_.getSuperclass).takeWhile(_ != null).flatMap(_.getDeclaredFields)
        .filterNot(f => java.lang.reflect.Modifier.isStatic(f.getModifiers) || f.isSynthetic || f.getName.startsWith("bitmap$") || f.getName == "$outer" || f.getName.contains("$mc")).size
  }

  // `most`: a class may be named with its value, and what may be larger than it looks counts as unknown.
  private final class Walk(stopAt: Long, perCharacter: Int, perNumber: Int, perObject: Int, perName: Int, unknown: Long, most: Boolean, perNone: Int = 6) {
    private var bytes = 0L
    private var depth = 0

    def size(value: Any): Long = { add(value); bytes }

    private def past: Boolean = bytes > stopAt

    private def add(value: Any): Unit = if (depth >= MaxDepth) bytes += unknown else {
      depth += 1
      counted(value)
      depth -= 1
    }

    private def counted(value: Any): Unit = value match {
      case null | None => bytes += perNone // a field without a value is not written
      case s: String =>
        bytes += s.length.toLong * perCharacter + (if (most) 3 else 2)
        if (most && !past && s.indexOf(0) >= 0) bytes += unknown // PostgreSQL stores no such character: it is refused when written
      case d: Double if most && !java.lang.Double.isFinite(d) => bytes += unknown // JSON has no such number
      case f: Float if most && !java.lang.Float.isFinite(f) => bytes += unknown
      case _: Boolean | _: Int | _: Long | _: Double | _: Float | _: Short | _: Byte | _: Char => bytes += perNumber
      case Some(x) =>
        if (most) bytes += 12
        add(x)
      case m: scala.collection.Map[_, _] => each(m.iterator.flatMap { case (k, v) => Iterator(k, v) })
      case i: Iterable[_] => each(i.iterator)
      case a: Array[_] => each(a.iterator)
      case p: Product if most && fields.get(p.getClass) > p.productArity => bytes += unknown
      case p: Product =>
        bytes += perObject + (if (most) p.getClass.getName.length else 0)
        val names = p.productElementNames
        val values = p.productIterator
        while (!past && values.hasNext) {
          if (perName > 0) bytes += names.next().length.toLong * perCharacter + perName
          add(values.next())
        }
      case _: AggregateId | _: SpaceId | _: AggregateVersion => bytes += perObject + perNumber // not case classes
      case t if t.getClass.getPackageName == "java.time" => bytes += (if (most) 128 else perNumber * 2)
      case _ => bytes += unknown
    }

    private def each(values: Iterator[Any]): Unit = {
      bytes += perObject
      while (!past && values.hasNext) {
        bytes += 1
        add(values.next())
      }
    }
  }
}
