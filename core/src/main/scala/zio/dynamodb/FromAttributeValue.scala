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

import zio.dynamodb.DynamoDBError.DecodingError

import java.time.Instant
import java.time.format.DateTimeParseException
import java.util.{ HashMap => JHashMap }
import scala.collection.Factory
import scala.annotation.implicitNotFound

/**
 * The decode-side counterpart to [[ToAttributeValue]] — converts a wire-level
 * [[AttributeValue]] back into a Scala value, used by the Low-Level API's item-reading
 * accessors. Instances for every primitive, `Option`, any collection (`List`, `Vector`, `Chunk`, ...),
 * `Map[String, _]`, and native DynamoDB set type are provided implicitly; write a custom instance for an
 * application-specific type rather than decoding to a supported type and converting after.
 */
@implicitNotFound(
  "No FromAttributeValue[${A}]: a field can't be read as ${A}. If ${A} comes from an untyped default such as " +
    "None or Nil, give the default a type (Set.empty[String]) or give the getter one (getOrElse[Set[String]](...)). " +
    "For a type of your own read from a nested map, define one with FromAttributeValue.fromItem"
)
trait FromAttributeValue[A] {
  def fromAttributeValue(av: AttributeValue): Either[DecodingError, A]
}

/** Built-in [[FromAttributeValue]] instances for primitives, collections, and `Option`. */
object FromAttributeValue extends FromAttributeValueLowPriority {

  def apply[A](implicit from: FromAttributeValue[A]): FromAttributeValue[A] = from

  implicit def optionFromAttributeValue[A](implicit ev: FromAttributeValue[A]): FromAttributeValue[Option[A]] = {
    case AttributeValue.Null =>
      Right(None)
    case av: AttributeValue  =>
      ev.fromAttributeValue(av).map(Some(_))
  }

  implicit val binaryFromAttributeValue: FromAttributeValue[Iterable[Byte]] = {
    case AttributeValue.Binary(b) => Right(b)
    case av                       =>
      Left(DecodingError.typeMismatch("Binary", av.typeName))
  }

  // A Number is what both APIs write; 2.x wrote a Binary of one byte.
  implicit val byteFromAttributeValue: FromAttributeValue[Byte] = {
    case AttributeValue.Number(bd) => Right(bd.byteValue)
    case AttributeValue.Binary(b)  => b.headOption.toRight(DecodingError.failure("an empty Binary has no byte to read"))
    case av                        =>
      Left(DecodingError.typeMismatch("Number or Binary", av.typeName))
  }

  implicit val byteSetFromAttributeValue: FromAttributeValue[Set[Byte]] = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet.map(_.byteValue))
    case av                              =>
      Left(DecodingError.typeMismatch("NumberSet", av.typeName))
  }

  implicit def binarySetFromAttributeValue: FromAttributeValue[Iterable[Iterable[Byte]]] = {
    case AttributeValue.BinarySet(set) => Right(set)
    case av                            =>
      Left(DecodingError.typeMismatch("BinarySet", av.typeName))
  }

  // Any other collection of bytes, and of byte collections, is read from a Binary / BinarySet - the forms
  // ToAttributeValue writes them as. Iterable[Byte] and Iterable[Iterable[Byte]] above return the stored value
  // without copying.
  implicit def binaryCollectionFromAttributeValue[Col[_]](implicit
    factory: Factory[Byte, Col[Byte]]
  ): FromAttributeValue[Col[Byte]] = {
    case AttributeValue.Binary(b) => Right(factory.fromSpecific(b))
    case av                       => Left(DecodingError.typeMismatch("Binary", av.typeName))
  }

  implicit def binarySetCollectionFromAttributeValue[Col1[_], Col2[_]](implicit
    outer: Factory[Col2[Byte], Col1[Col2[Byte]]],
    inner: Factory[Byte, Col2[Byte]]
  ): FromAttributeValue[Col1[Col2[Byte]]] = {
    case AttributeValue.BinarySet(set) => Right(outer.fromSpecific(set.iterator.map(inner.fromSpecific)))
    case av                            => Left(DecodingError.typeMismatch("BinarySet", av.typeName))
  }

  implicit val booleanFromAttributeValue: FromAttributeValue[Boolean] = {
    case AttributeValue.Bool(b) => Right(b)
    case av                     =>
      Left(DecodingError.typeMismatch("Boolean", av.typeName))
  }

  implicit val stringFromAttributeValue: FromAttributeValue[String] = {
    case AttributeValue.String(s) => Right(s)
    case av                       =>
      Left(DecodingError.typeMismatch("String", av.typeName))
  }

  implicit val instantFromAttributeValue: FromAttributeValue[Instant] = {
    case AttributeValue.String(s) =>
      try Right(Instant.parse(s))
      catch { case _: DateTimeParseException => Left(DecodingError.failure(s"'$s' isn't a valid Instant")) }
    case av                       =>
      Left(DecodingError.typeMismatch("String", av.typeName))
  }

  implicit val shortFromAttributeValue: FromAttributeValue[Short]                   = {
    case AttributeValue.Number(bd) => Right(bd.shortValue)
    case av                        =>
      Left(DecodingError.typeMismatch("Number", av.typeName))
  }
  implicit val shortSetFromAttributeValue: FromAttributeValue[Set[Short]]           = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet.map(_.shortValue))
    case av                              =>
      Left(DecodingError.typeMismatch("NumberSet", av.typeName))
  }
  implicit val intFromAttributeValue: FromAttributeValue[Int]                       = {
    case AttributeValue.Number(bd) => Right(bd.intValue)
    case av                        => Left(DecodingError.typeMismatch("Number", av.typeName))
  }
  implicit val intSetFromAttributeValue: FromAttributeValue[Set[Int]]               = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet.map(_.intValue))
    case av                              =>
      Left(DecodingError.typeMismatch("NumberSet", av.typeName))
  }
  implicit val longFromAttributeValue: FromAttributeValue[Long]                     = {
    case AttributeValue.Number(bd) => Right(bd.longValue)
    case av                        => Left(DecodingError.typeMismatch("Number", av.typeName))
  }
  implicit val longSetFromAttributeValue: FromAttributeValue[Set[Long]]             = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet.map(_.longValue))
    case av                              =>
      Left(DecodingError.typeMismatch("NumberSet", av.typeName))
  }
  implicit val floatFromAttributeValue: FromAttributeValue[Float]                   = {
    case AttributeValue.Number(bd) => Right(bd.floatValue)
    case av                        =>
      Left(DecodingError.typeMismatch("Number", av.typeName))
  }
  implicit val floatSetFromAttributeValue: FromAttributeValue[Set[Float]]           = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet.map(_.floatValue))
    case av                              =>
      Left(DecodingError.typeMismatch("NumberSet", av.typeName))
  }
  implicit val doubleFromAttributeValue: FromAttributeValue[Double]                 = {
    case AttributeValue.Number(bd) => Right(bd.doubleValue)
    case av                        =>
      Left(DecodingError.typeMismatch("Number", av.typeName))
  }
  implicit val doubleSetFromAttributeValue: FromAttributeValue[Set[Double]]         = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet.map(_.doubleValue))
    case av                              =>
      Left(DecodingError.typeMismatch("NumberSet", av.typeName))
  }
  implicit val bigDecimalFromAttributeValue: FromAttributeValue[BigDecimal]         = {
    case AttributeValue.Number(bd) => Right(bd)
    case av                        =>
      Left(DecodingError.typeMismatch("Number", av.typeName))
  }
  implicit val bigDecimalSetFromAttributeValue: FromAttributeValue[Set[BigDecimal]] = {
    case AttributeValue.NumberSet(bdSet) => Right(bdSet)
    case av                              =>
      Left(
        DecodingError.typeMismatch("NumberSet", av.typeName)
      )
  }

  implicit def mapFromAttributeValue[A](implicit ev: FromAttributeValue[A]): FromAttributeValue[Map[String, A]] = {
    case AttributeValue.Map(map) => decodeMap(map, ev)
    case av                      => Left(DecodingError.typeMismatch("Map", av.typeName))
  }

  // Built in one pass; every entry that doesn't decode is reported, with its key.
  private def decodeMap[A](
    map: Map[AttributeValue.String, AttributeValue],
    ev: FromAttributeValue[A]
  ): Either[DecodingError, Map[String, A]] = {
    val builder                         = Map.newBuilder[String, A]
    var errors: DecodingError.Collector = null
    val it                              = map.iterator
    while (it.hasNext) {
      val (key, av) = it.next()
      ev.fromAttributeValue(av) match {
        case Right(a) => if (errors eq null) builder += ((key.value, a))
        case Left(e)  =>
          if (errors eq null) errors = new DecodingError.Collector
          errors.addAtName(e, key.value)
      }
    }
    if (errors eq null) Right(builder.result()) else Left(errors.result())
  }

  implicit def stringSetFromAttributeValue: FromAttributeValue[Set[String]] = {
    case AttributeValue.StringSet(set) => Right(set)
    case av                            =>
      Left(DecodingError.typeMismatch("StringSet", av.typeName))
  }

  implicit val attrMapFromAttributeValue: FromAttributeValue[AttrMap] = {
    case AttributeValue.Map(map) =>
      // Unwrap the AttributeValue.String keys to plain String in a single pass into a
      // JHashMap, then wrap it (no copy) via AttrMap.fromJavaMap — rather than building
      // two throwaway immutable maps (`.toMap` then `.map`).
      val jm = new JHashMap[String, AttributeValue](map.size * 2)
      map match {
        case jmap: JMapView[_, _] =>
          val it = jmap.underlying.entrySet().iterator()
          while (it.hasNext) {
            val e = it.next()
            jm.put(e.getKey.asInstanceOf[AttributeValue.String].value, e.getValue.asInstanceOf[AttributeValue])
          }
        case m                    =>
          m.foreach { case (k, v) => jm.put(k.value, v) }
      }
      Right(AttrMap.fromJavaMap(jm))
    case av                      => Left(DecodingError.typeMismatch("Map", av.typeName))
  }

  /**
   * Reads an `A` from a nested map with `f` - for example `FromAttributeValue.fromItem(Address.fromItem)` - so it can
   * be read with [[AttrMap.get]] or [[AttrMap.find]], and in a list or a map like any other type.
   */
  def fromItem[A](f: AttrMap => Either[DecodingError, A]): FromAttributeValue[A] =
    (av: AttributeValue) => attrMapFromAttributeValue.fromAttributeValue(av).flatMap(f)

}

trait FromAttributeValueLowPriority {

  // Any other collection (List, Vector, Seq, Iterable, Chunk, ...) is read from a List, built in one pass. Every
  // element that doesn't decode is reported, with its index. Low priority so the set and byte instances win.
  implicit def collectionFromAttributeValue[Col[_], A](implicit
    element: FromAttributeValue[A],
    factory: Factory[A, Col[A]]
  ): FromAttributeValue[Col[A]] = {
    case AttributeValue.List(list) => FromAttributeValueLowPriority.decodeList(list, element, factory)
    case av                        => Left(DecodingError.typeMismatch("List", av.typeName))
  }
}

private object FromAttributeValueLowPriority {
  def decodeList[A, C](
    list: Iterable[AttributeValue],
    element: FromAttributeValue[A],
    factory: Factory[A, C]
  ): Either[DecodingError, C] = {
    val builder                         = factory.newBuilder
    var errors: DecodingError.Collector = null
    val it                              = list.iterator
    var index                           = 0
    while (it.hasNext) {
      element.fromAttributeValue(it.next()) match {
        case Right(a) => if (errors eq null) builder += a
        case Left(e)  =>
          if (errors eq null) errors = new DecodingError.Collector
          errors.addAtIndex(e, index)
      }
      index += 1
    }
    if (errors eq null) Right(builder.result()) else Left(errors.result())
  }
}
