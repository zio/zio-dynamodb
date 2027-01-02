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

package zio.dynamodb.blocks.schema

import zio.blocks.chunk.Chunk
import zio.blocks.schema.Schema
import zio.dynamodb.{ AttributeValue, FromAttributeValue, ToAttributeValue }
import zio.test._

import java.time.Instant

// The Low-Level API must write each type it supports as a default codec does, and each must read what the other
// wrote. Otherwise a key or a comparison written with one API doesn't match an item stored with the other. The two
// also report a value they can't read with the same error.
object LowLevelHighLevelFormatSpec extends ZIOSpecDefault {

  private def sameFormat[A: ToAttributeValue: FromAttributeValue: Schema](label: String)(values: A*) =
    sameFormatReadAs[A, A](label)(values: _*)(identity)

  // For a type the Low-Level API reads as a more general one, e.g. a List as an Iterable. `contents` compares
  // collections by their elements, as the type read back can be a different collection.
  private def sameFormatReadAs[A: ToAttributeValue: Schema, R: FromAttributeValue](label: String)(values: A*)(
    expected: A => R,
    contents: R => Any = (r: R) => r
  ) =
    test(label) {
      val codec                          = Schema[A].deriving(DynamoDBCodecDeriver).derive
      val lowLevel: Seq[AttributeValue]  = values.map(ToAttributeValue[A].toAttributeValue)
      val highLevel: Seq[AttributeValue] = values.map(codec.encoder(_))
      assertTrue(
        lowLevel == highLevel,
        highLevel.map(FromAttributeValue[R].fromAttributeValue(_).map(contents)) ==
          values.map(v => Right(contents(expected(v)))),
        lowLevel.map(codec.decoder(_)) == values.map(Right(_))
      )
    }

  private def sameError[A: FromAttributeValue: Schema](label: String)(stored: AttributeValue, message: String) =
    test(label) {
      val codec = Schema[A].deriving(DynamoDBCodecDeriver).derive
      assertTrue(
        FromAttributeValue[A].fromAttributeValue(stored).left.map(_.message) == Left(message),
        codec.decoder(stored).left.map(_.message) == Left(message)
      )
    }

  private val notANumber = "expected Number, found String"

  def spec = suite("the Low-Level API and a default codec")(formatSuite, errorSuite)

  private val formatSuite = suite("write the same format and read each other's")(
    sameFormat[String]("String")("a", ""),
    sameFormat[Boolean]("Boolean")(true, false),
    sameFormat[Byte]("Byte")(Byte.MinValue, -1, 0, Byte.MaxValue),
    sameFormat[Short]("Short")(Short.MinValue, 1),
    sameFormat[Int]("Int")(Int.MinValue, 1),
    sameFormat[Long]("Long")(Long.MinValue, 1L),
    sameFormat[Float]("Float")(0.1f, -1.5f),
    sameFormat[Double]("Double")(0.1, -1.5),
    sameFormat[BigDecimal]("BigDecimal")(BigDecimal("9.99")),
    sameFormat[Instant]("Instant")(Instant.EPOCH, Instant.ofEpochMilli(500)),
    sameFormat[Set[String]]("Set[String]")(Set("a", "b")),
    sameFormat[Set[Byte]]("Set[Byte]")(Set(-1, 1)),
    sameFormat[Set[Short]]("Set[Short]")(Set(1, 2)),
    sameFormat[Set[Int]]("Set[Int]")(Set(1, 2)),
    sameFormat[Set[Long]]("Set[Long]")(Set(1L, 2L)),
    sameFormat[Set[Float]]("Set[Float]")(Set(0.1f, 2f)),
    sameFormat[Set[Double]]("Set[Double]")(Set(0.1, 2.0)),
    sameFormat[Set[BigDecimal]]("Set[BigDecimal]")(Set(BigDecimal("9.99"))),
    sameFormatReadAs[Chunk[Byte], Iterable[Byte]]("Chunk[Byte]")(Chunk[Byte](1, 2))(_.toList),
    sameFormatReadAs[List[Byte], Iterable[Byte]]("List[Byte]")(List[Byte](1, 2))(identity),
    sameFormatReadAs[Set[Chunk[Byte]], Iterable[Iterable[Byte]]]("Set[Chunk[Byte]]")(Set(Chunk[Byte](1, 2)))(
      identity,
      _.map(_.toList).toSet
    ),
    sameFormatReadAs[List[String], Iterable[String]]("List[String]")(List("a", "b"))(identity),
    sameFormatReadAs[List[Int], Iterable[Int]]("List[Int]")(List(1, 2))(identity),
    sameFormat[Map[String, Int]]("Map[String, Int]")(Map("a" -> 1)),
    sameFormat[Option[Int]]("Option[Int]")(Some(1), None),
    test("an empty set in a list or map, which a default codec writes as NULL, is read as a None") {
      val list = Schema[List[Set[String]]].deriving(DynamoDBCodecDeriver).derive.encoder(List(Set("a"), Set.empty))
      val map  = Schema[Map[String, Set[Int]]].deriving(DynamoDBCodecDeriver).derive.encoder(Map("k" -> Set.empty))
      assertTrue(
        FromAttributeValue[Iterable[Option[Set[String]]]].fromAttributeValue(list).map(_.toList) ==
          Right(List(Some(Set("a")), None)),
        FromAttributeValue[Map[String, Option[Set[Int]]]].fromAttributeValue(map) == Right(Map("k" -> None))
      )
    }
  )

  private val errorSuite = suite("report a value they can't read with the same error")(
    sameError[String]("String")(AttributeValue.Number(1), "expected String, found Number"),
    sameError[Boolean]("Boolean")(AttributeValue.String("yes"), "expected Boolean, found String"),
    sameError[Short]("Short")(AttributeValue.String("1"), notANumber),
    sameError[Int]("Int")(AttributeValue.String("1"), notANumber),
    sameError[Long]("Long")(AttributeValue.String("1"), notANumber),
    sameError[Float]("Float")(AttributeValue.String("1"), notANumber),
    sameError[Double]("Double")(AttributeValue.String("1"), notANumber),
    sameError[BigDecimal]("BigDecimal")(AttributeValue.String("1"), notANumber),
    sameError[Instant]("Instant stored as another type")(AttributeValue.Number(1), "expected String, found Number"),
    sameError[Instant]("Instant that doesn't parse")(AttributeValue.String("noon"), "'noon' isn't a valid Instant"),
    sameError[Byte]("Byte out of range")(number("300"), "300 doesn't fit in Byte"),
    sameError[Short]("Short out of range")(number("40000"), "40000 doesn't fit in Short"),
    sameError[Int]("Int out of range")(number("5000000000"), "5000000000 doesn't fit in Int"),
    sameError[Long]("Long out of range")(number("9223372036854775808"), "9223372036854775808 doesn't fit in Long"),
    sameError[Int]("Int with a fraction")(number("3.7"), "3.7 isn't a whole number, so can't be read as Int"),
    sameError[Set[Int]]("every element of an integer set that doesn't fit")(
      AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal("5000000000"), BigDecimal("2.5"))),
      "5000000000 doesn't fit in Int; 2.5 isn't a whole number, so can't be read as Int"
    )
  )

  private def number(n: String): AttributeValue = AttributeValue.Number(BigDecimal(n))
}
