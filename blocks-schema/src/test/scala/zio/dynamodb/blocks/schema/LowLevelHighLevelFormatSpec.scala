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
import zio.dynamodb.{ AttributeValue, ToAttributeValue }
import zio.test._

import java.time.Instant

// The Low-Level API must write each type it supports as a default codec does. Otherwise a key or a comparison written
// with one API doesn't match an item stored with the other.
object LowLevelHighLevelFormatSpec extends ZIOSpecDefault {

  private def sameFormat[A](label: String)(values: A*)(implicit to: ToAttributeValue[A], schema: Schema[A]) =
    test(label) {
      val codec                          = schema.deriving(DynamoDBCodecDeriver).derive
      val lowLevel: Seq[AttributeValue]  = values.map(to.toAttributeValue)
      val highLevel: Seq[AttributeValue] = values.map(codec.encoder(_))
      assertTrue(lowLevel == highLevel)
    }

  def spec = suite("the Low-Level API and a default codec write the same format")(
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
    sameFormat[Chunk[Byte]]("Chunk[Byte]")(Chunk[Byte](1, 2)),
    sameFormat[List[Byte]]("List[Byte]")(List[Byte](1, 2)),
    sameFormat[Set[Chunk[Byte]]]("Set[Chunk[Byte]]")(Set(Chunk[Byte](1, 2))),
    sameFormat[List[String]]("List[String]")(List("a", "b")),
    sameFormat[List[Int]]("List[Int]")(List(1, 2)),
    sameFormat[Map[String, Int]]("Map[String, Int]")(Map("a" -> 1)),
    sameFormat[Option[Int]]("Option[Int]")(Some(1), None)
  )
}
