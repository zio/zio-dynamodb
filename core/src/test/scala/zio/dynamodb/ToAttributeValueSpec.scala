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

import zio.blocks.chunk.Chunk
import zio.test._
import zio.test.Assertion.{ equalTo, hasField, isSome, isSubtype }

import java.time.Instant

object ToAttributeValueSpec extends ZIOSpecDefault {

  private def to[A: ToAttributeValue](a: A): AttributeValue = ToAttributeValue[A].toAttributeValue(a)

  private def rejected(a: => Any): Option[Throwable] = scala.util.Try(a).failed.toOption

  private val isNaN: Assertion[Option[Throwable]] = rejectedWith("NaN")

  private def rejectedWith(value: String): Assertion[Option[Throwable]] =
    isSome(
      isSubtype[IllegalArgumentException](
        hasField("message", _.getMessage, equalTo(s"DynamoDB numbers can't be NaN or infinite; got $value"))
      )
    )

  def spec = suite("ToAttributeValue")(
    suite("primitive types")(
      test("String") {
        assertTrue(to("hello") == AttributeValue.String("hello"))
      },
      test("Boolean true") {
        assertTrue(to(true) == AttributeValue.Bool(true))
      },
      test("Boolean false") {
        assertTrue(to(false) == AttributeValue.Bool(false))
      },
      test("Int") {
        assertTrue(to(42) == AttributeValue.Number(BigDecimal(42)))
      },
      test("Long") {
        assertTrue(to(42L) == AttributeValue.Number(BigDecimal(42L)))
      },
      test("Double") {
        assertTrue(to(1.5) == AttributeValue.Number(BigDecimal(1.5)))
      },
      test("Float") {
        assertTrue(to(1.5f) == AttributeValue.Number(BigDecimal.decimal(1.5f)))
      },
      test("Short") {
        assertTrue(to(5.toShort) == AttributeValue.Number(BigDecimal("5")))
      },
      test("BigDecimal") {
        assertTrue(to(BigDecimal(99)) == AttributeValue.Number(BigDecimal(99)))
      },
      test("Instant, always with nine fraction digits") {
        assertTrue(
          to(Instant.parse("2024-01-01T00:00:00Z")) == AttributeValue.String("2024-01-01T00:00:00.000000000Z"),
          to(Instant.parse("2024-01-01T00:00:00.5Z")) == AttributeValue.String("2024-01-01T00:00:00.500000000Z")
        )
      },
      test("Byte") {
        assertTrue(to(42.toByte) == AttributeValue.Number(BigDecimal(42)))
      },
      test("Null") {
        assertTrue(to[Null](null) == AttributeValue.Null)
      }
    ),
    suite("Option")(
      test("Some(value) encodes the inner value") {
        assertTrue(to(Some("hello"): Option[String]) == AttributeValue.String("hello"))
      },
      test("None encodes as AttributeValue.Null") {
        assertTrue(to(Option.empty[String]) == AttributeValue.Null)
      }
    ),
    suite("NaN and infinite numbers throw a clear IllegalArgumentException")(
      test("Double and Float, alone and in sets and collections") {
        assert(rejected(to(Double.NaN)))(isNaN) &&
        assert(rejected(to(Double.PositiveInfinity)))(rejectedWith("Infinity")) &&
        assert(rejected(to(Double.NegativeInfinity)))(rejectedWith("-Infinity")) &&
        assert(rejected(to(Float.NaN)))(isNaN) &&
        assert(rejected(to(Float.PositiveInfinity)))(rejectedWith("Infinity")) &&
        assert(rejected(to(Set(1.0, Double.NaN))))(isNaN) &&
        assert(rejected(to(Set(Float.NaN))))(isNaN) &&
        assert(rejected(to(List(1.0, Double.NaN))))(isNaN) &&
        assert(rejected(to(Map("d" -> Double.NaN))))(isNaN)
      },
      test("Item, PrimaryKey, conditions and updates") {
        assert(rejected(Item("id" -> "1", "d" -> Double.NaN)))(isNaN) &&
        assert(rejected(PrimaryKey("id" -> Double.NaN)))(isNaN) &&
        assert(rejected(ProjectionExpression.$("d") === Double.NaN))(isNaN) &&
        assert(rejected(ProjectionExpression.$("d").set(Double.NaN)))(isNaN) &&
        assert(rejected(ProjectionExpression.$("d").add(Double.PositiveInfinity)))(rejectedWith("Infinity"))
      },
      test("finite values encode as before") {
        assertTrue(
          to(Double.MaxValue) == AttributeValue.Number(BigDecimal(Double.MaxValue)),
          to(-0.0) == AttributeValue.Number(BigDecimal(-0.0)),
          to(Float.MinPositiveValue) == AttributeValue.Number(BigDecimal.decimal(Float.MinPositiveValue))
        )
      }
    ),
    suite("Set types")(
      test("Set[String]") {
        assertTrue(to(Set("a", "b")) == AttributeValue.StringSet(Set("a", "b")))
      },
      test("Set[Byte]") {
        assertTrue(to(Set(1.toByte)) == AttributeValue.NumberSet(Set(BigDecimal(1))))
      },
      test("Set[Int]") {
        assertTrue(to(Set(1, 2)) == AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(2))))
      },
      test("Set[Long]") {
        assertTrue(to(Set(1L, 2L)) == AttributeValue.NumberSet(Set(BigDecimal(1L), BigDecimal(2L))))
      },
      test("Set[Double]") {
        assertTrue(to(Set(1.0, 2.0)) == AttributeValue.NumberSet(Set(BigDecimal(1.0), BigDecimal(2.0))))
      },
      test("Set[Float]") {
        assertTrue(to(Set(1.0f)) == AttributeValue.NumberSet(Set(BigDecimal.decimal(1.0f))))
      },
      test("Set[Short]") {
        val s: Set[Short] = Set(1.toShort, 2.toShort)
        assertTrue(to(s) == AttributeValue.NumberSet(s.map(sh => BigDecimal(sh.toString))))
      },
      test("Set[BigDecimal]") {
        assertTrue(to(Set(BigDecimal(1), BigDecimal(2))) == AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(2))))
      }
    ),
    suite("collection types")(
      test("List[String] becomes AttributeValue.List") {
        assert(to(List("a", "b")))(
          isSubtype[AttributeValue.List](
            hasField(
              "value",
              _.value.toList,
              equalTo(List[AttributeValue](AttributeValue.String("a"), AttributeValue.String("b")))
            )
          )
        )
      },
      test("Iterable[Int] becomes AttributeValue.List") {
        assert(to(Iterable(1, 2)))(
          isSubtype[AttributeValue.List](
            hasField(
              "value",
              _.value.toList,
              equalTo(List[AttributeValue](AttributeValue.Number(BigDecimal(1)), AttributeValue.Number(BigDecimal(2))))
            )
          )
        )
      }
    ),
    suite("AttrMap")(
      test("AttrMap becomes AttributeValue.Map with AttributeValue.String keys") {
        val m = Item("id" -> "1", "n" -> 42)
        assert(to(m))(
          isSubtype[AttributeValue.Map](
            hasField[AttributeValue.Map, Option[AttributeValue]](
              "value",
              _.value.get(AttributeValue.String("id")),
              isSome(equalTo(AttributeValue.String("1")))
            ) &&
              hasField[AttributeValue.Map, Option[AttributeValue]](
                "value",
                _.value.get(AttributeValue.String("n")),
                isSome(equalTo(AttributeValue.Number(BigDecimal(42))))
              )
          )
        )
      }
    ),
    suite("Map[String, A]")(
      test("Map[String, Int] becomes AttributeValue.Map") {
        val m = Map("a" -> 1, "b" -> 2)
        assert(to(m))(
          isSubtype[AttributeValue.Map](
            hasField[AttributeValue.Map, Option[AttributeValue]](
              "value",
              _.value.get(AttributeValue.String("a")),
              isSome(equalTo(AttributeValue.Number(BigDecimal(1))))
            ) &&
              hasField[AttributeValue.Map, Option[AttributeValue]](
                "value",
                _.value.get(AttributeValue.String("b")),
                isSome(equalTo(AttributeValue.Number(BigDecimal(2))))
              )
          )
        )
      }
    ),
    suite("AttributeValue identity")(
      test("AttributeValue passes through unchanged") {
        val av: AttributeValue = AttributeValue.String("x")
        assertTrue(ToAttributeValue[AttributeValue].toAttributeValue(av) == av)
      }
    )
  )
}
