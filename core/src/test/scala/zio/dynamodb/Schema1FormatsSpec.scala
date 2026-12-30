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

import zio.dynamodb.ProjectionExpression.$
import zio.test._

import java.time.Instant

object Schema1FormatsSpec extends ZIOSpecDefault {

  private val b: Byte              = 7
  private val bytes: Set[Byte]     = Set[Byte](1, 2, 3)
  private val wholeSecond: Instant = Instant.parse("2026-01-01T00:00:00Z")
  private val millis: Instant      = Instant.parse("2026-01-01T00:00:00.120Z")

  // The forms 2.x stored.
  private val oldByte: AttributeValue        = AttributeValue.Binary(Array(b))
  private val oldBytes: AttributeValue       = AttributeValue.Binary(bytes)
  private val oldWholeSecond: AttributeValue = AttributeValue.String("2026-01-01T00:00:00Z")
  private val oldMillis: AttributeValue      = AttributeValue.String("2026-01-01T00:00:00.120Z")

  // The forms 3.x stores by default.
  private val newByte: AttributeValue        = AttributeValue.Number(BigDecimal(7))
  private val newBytes: AttributeValue       = AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(2), BigDecimal(3)))
  private val newWholeSecond: AttributeValue = AttributeValue.String("2026-01-01T00:00:00.000000000Z")

  def spec = suite("Schema1Formats")(
    suite("with the import, values are written in the 2.x form")(
      test("ToAttributeValue") {
        import Schema1Formats._
        assertTrue(
          ToAttributeValue[Byte].toAttributeValue(b) == oldByte,
          ToAttributeValue[Set[Byte]].toAttributeValue(bytes) == oldBytes,
          ToAttributeValue[Instant].toAttributeValue(wholeSecond) == oldWholeSecond,
          ToAttributeValue[Instant].toAttributeValue(millis) == oldMillis
        )
      },
      test("Item and PrimaryKey") {
        import Schema1Formats._
        assertTrue(
          Item("b" -> b, "s" -> bytes, "t" -> millis) == Item("b" -> oldByte, "s" -> oldBytes, "t" -> oldMillis),
          PrimaryKey("pk" -> wholeSecond, "sk" -> b) == PrimaryKey("pk" -> oldWholeSecond, "sk" -> oldByte)
        )
      },
      test("values nested in an Option, a list or a map") {
        import Schema1Formats._
        assertTrue(
          Item("o" -> Option(wholeSecond)) == Item("o" -> oldWholeSecond),
          Item("l" -> List(wholeSecond, millis)) == Item("l" -> List(oldWholeSecond, oldMillis)),
          Item("m" -> Map("b" -> b)) == Item("m" -> Map("b" -> oldByte))
        )
      },
      test("key conditions") {
        import Schema1Formats._
        assertTrue(
          ($("pk").partitionKey === wholeSecond) == ($("pk").partitionKey === oldWholeSecond),
          ($("pk").partitionKey === "x" && $("sk").sortKey === b) ==
            ($("pk").partitionKey === "x" && $("sk").sortKey === oldByte),
          ($("pk").partitionKey === "x" && $("sk").sortKey > millis) ==
            ($("pk").partitionKey === "x" && $("sk").sortKey > oldMillis)
        )
      },
      test("conditions and filters") {
        import Schema1Formats._
        assertTrue(
          ($("b") === b) == ($("b") === oldByte),
          ($("s") === bytes) == ($("s") === oldBytes),
          ($("t").between(wholeSecond, millis)) == ($("t").between(oldWholeSecond, oldMillis)),
          ($("t").in(wholeSecond, millis)) == ($("t").in(oldWholeSecond, oldMillis)),
          ($("t") > wholeSecond) == ($("t") > oldWholeSecond)
        )
      },
      test("update actions") {
        import Schema1Formats._
        assertTrue(
          $("b").set(b).operand == UpdateExpression.SetOperand.ValueOperand[Byte](oldByte),
          $("s").set(bytes).operand == UpdateExpression.SetOperand.ValueOperand[Set[Byte]](oldBytes),
          $("t").set(millis).operand == UpdateExpression.SetOperand.ValueOperand[Instant](oldMillis)
        )
      }
    ),
    suite("without the import")(
      test("values are written in the 3.x form") {
        assertTrue(
          ToAttributeValue[Byte].toAttributeValue(b) == newByte,
          ToAttributeValue[Set[Byte]].toAttributeValue(bytes) == newBytes,
          ToAttributeValue[Instant].toAttributeValue(wholeSecond) == newWholeSecond,
          Item("b" -> b, "s" -> bytes, "t" -> wholeSecond) == Item(
            "b" -> newByte,
            "s" -> newBytes,
            "t" -> newWholeSecond
          )
        )
      }
    ),
    suite("the default instances read both forms")(
      test("Byte, Set[Byte] and Instant") {
        assertTrue(
          FromAttributeValue[Byte].fromAttributeValue(oldByte) == Right(b),
          FromAttributeValue[Byte].fromAttributeValue(newByte) == Right(b),
          FromAttributeValue[Set[Byte]].fromAttributeValue(oldBytes) == Right(bytes),
          FromAttributeValue[Set[Byte]].fromAttributeValue(newBytes) == Right(bytes),
          FromAttributeValue[Instant].fromAttributeValue(oldMillis) == Right(millis),
          FromAttributeValue[Instant].fromAttributeValue(newWholeSecond) == Right(wholeSecond)
        )
      },
      test("an empty Set[Byte] stored as a Binary") {
        assertTrue(
          FromAttributeValue[Set[Byte]].fromAttributeValue(AttributeValue.Binary(Array.empty[Byte])) == Right(
            Set.empty[Byte]
          )
        )
      },
      test("a Binary that repeats a byte isn't a Set[Byte]") {
        val result = FromAttributeValue[Set[Byte]].fromAttributeValue(AttributeValue.Binary(Array[Byte](1, 1)))
        assertTrue(result.left.exists(_.getMessage.contains("can't repeat a byte")))
      }
    )
  )
}
