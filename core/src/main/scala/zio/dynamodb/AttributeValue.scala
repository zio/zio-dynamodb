/*
 * Copyright 2021-2026 John A. De Goes and the ZIO Contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package zio.dynamodb

import scala.collection.immutable.Set
import scala.util.Try

/**
 * The library's internal representation of a single DynamoDB attribute value — the wire
 * format both API levels ultimately encode to and decode from before/after talking to the
 * AWS SDK. An `Item`/`AttrMap` is a `Map[String, AttributeValue]`.
 */
sealed trait AttributeValue extends Serializable { self =>

  /** The case's name, e.g. `"AttributeValue.Number"`. Decoding errors use the short DynamoDB type name instead. */
  final def showType: String =
    self match {
      case _: AttributeValue.Binary    => "AttributeValue.Binary"
      case _: AttributeValue.BinarySet => "AttributeValue.BinarySet"
      case _: AttributeValue.Bool      => "AttributeValue.Bool"
      case _: AttributeValue.List      => "AttributeValue.List"
      case _: AttributeValue.Map       => "AttributeValue.Map"
      case _: AttributeValue.Number    => "AttributeValue.Number"
      case _: AttributeValue.NumberSet => "AttributeValue.NumberSet"
      case _: AttributeValue.Null.type => "AttributeValue.Null"
      case _: AttributeValue.String    => "AttributeValue.String"
      case _: AttributeValue.StringSet => "AttributeValue.StringSet"
    }

  /** The DynamoDB type's short name, e.g. `"Number"` or `"StringSet"` - for decode error messages. */
  private[dynamodb] def typeName: String =
    self match {
      case _: AttributeValue.Binary    => "Binary"
      case _: AttributeValue.BinarySet => "BinarySet"
      case _: AttributeValue.Bool      => "Boolean"
      case _: AttributeValue.List      => "List"
      case _: AttributeValue.Map       => "Map"
      case _: AttributeValue.Number    => "Number"
      case _: AttributeValue.NumberSet => "NumberSet"
      case _: AttributeValue.Null.type => "Null"
      case _: AttributeValue.String    => "String"
      case _: AttributeValue.StringSet => "StringSet"
    }
}

/** Holds every [[AttributeValue]] case. */
object AttributeValue {
  import Predef.{ String => ScalaString }
  import scala.collection.immutable.{ Map => ScalaMap }

  /**
   * A binary value. Zero-copy by design: `value` is the stored array itself, and `Binary(array)`
   * wraps the array without copying. A derived codec shares the array with a model's `Array[Byte]`
   * field whenever the bytes are stored as a `Binary`: always on decode, and on encode unless
   * `withSchema1ByteSequenceCompatibility(ReadBothWriteOld)` writes 2.x's per-byte list instead.
   * Don't mutate an array once it's in a `Binary` (or in a model you've encoded or decoded) - use
   * `Chunk[Byte]` fields for immutable bytes.
   */
  final class Binary(val value: Array[Byte])                    extends AttributeValue {
    override def equals(that: Any): Boolean = that match {
      case b: Binary => java.util.Arrays.equals(value, b.value)
      case _         => false
    }
    override def hashCode: Int              = java.util.Arrays.hashCode(value)
    override def toString: ScalaString      = s"Binary(${java.util.Arrays.toString(value)})"
  }
  object Binary {
    def apply(value: Array[Byte]): Binary       = new Binary(value)
    def apply(value: Iterable[Byte]): Binary    = new Binary(value.toArray)
    def unapply(b: Binary): Option[Array[Byte]] = Some(b.value)

    // Produces the ZIO DynamoDB / schema1 List-of-Number representation for migration tooling.
    private[dynamodb] def toListOfNumbers(bytes: Array[Byte]): AttributeValue.List = {
      val avs = new Array[AttributeValue](bytes.length)
      var i   = 0
      while (i < bytes.length) { avs(i) = AttributeValue.Number(BigDecimal.valueOf(bytes(i).toLong)); i += 1 }
      AttributeValue.List(scala.collection.immutable.ArraySeq.unsafeWrapArray(avs))
    }
  }
  // Not a case class: value's outer Iterable can be a Set or a Seq depending on how it was
  // built, and those never canEqual regardless of content. Normalizing to a Set before
  // comparing (like Binary does for Array[Byte] above) makes equality depend on the bytes only.
  final class BinarySet(val value: Iterable[Iterable[Byte]])    extends AttributeValue {
    private def normalized: Set[Iterable[Byte]] = value.toSet

    override def equals(that: Any): Boolean = that match {
      case b: BinarySet => normalized == b.normalized
      case _            => false
    }
    override def hashCode: Int              = normalized.hashCode
    override def toString: ScalaString      = s"BinarySet($value)"
  }
  object BinarySet {
    def apply(value: Iterable[Iterable[Byte]]): BinarySet       = new BinarySet(value)
    def unapply(b: BinarySet): Option[Iterable[Iterable[Byte]]] = Some(b.value)
  }
  final case class Bool(value: Boolean)                         extends AttributeValue
  final case class List(value: Iterable[AttributeValue])        extends AttributeValue { self =>
    private[dynamodb] def +(av: AttributeValue): List = List(self.value ++ Iterable(av))
  }
  final case class Number(value: BigDecimal)                    extends AttributeValue
  final case class NumberSet(value: Set[BigDecimal])            extends AttributeValue { self =>
    private[dynamodb] def +(s: ScalaString): Either[ScalaString, NumberSet] =
      Try(BigDecimal(s)).toEither.left.map(_.getMessage).map(n => NumberSet(self.value + n))
  }
  object NumberSet {
    val empty: NumberSet = NumberSet(Set.empty)
  }
  case object Null                                              extends AttributeValue
  final case class String(value: ScalaString)                   extends AttributeValue
  final case class StringSet(value: Set[ScalaString])           extends AttributeValue { self =>
    private[dynamodb] def +(s: ScalaString): StringSet = StringSet(self.value + s)
  }
  object StringSet {
    val empty: StringSet = StringSet(Set.empty)
  }
  object List {
    val empty: List = List(Iterable.empty)
  }
  final case class Map(value: ScalaMap[String, AttributeValue]) extends AttributeValue { self =>
    private[dynamodb] def +(t: (ScalaString, AttributeValue)): Map = {
      val (s, av) = t
      Map(self.value + ((String(s), av)))
    }
  }
  object Map {
    val empty: Map = Map(ScalaMap.empty)
  }
}
