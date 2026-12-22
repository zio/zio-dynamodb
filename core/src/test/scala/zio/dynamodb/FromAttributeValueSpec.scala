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

import zio.test._

import java.time.Instant

object FromAttributeValueSpec extends ZIOSpecDefault {

  private def from[A: FromAttributeValue](av: AttributeValue): Either[DynamoDBError.DecodingError, A] =
    FromAttributeValue[A].fromAttributeValue(av)

  private def number(n: String): AttributeValue = AttributeValue.Number(BigDecimal(n))

  private def causes[A](result: Either[DynamoDBError.DecodingError, A]): Option[Set[String]] =
    result.left.toOption.map(_.causes.map(_.message).toSet)

  def spec = suite("FromAttributeValue")(
    suite("integer types read only a whole number in range")(
      test("a number out of range is a Left, not a wrapped-around value") {
        assertTrue(
          from[Byte](number("300")).left.map(_.message) == Left("300 doesn't fit in Byte"),
          from[Short](number("-40000")).left.map(_.message) == Left("-40000 doesn't fit in Short"),
          from[Int](number("5000000000")).left.map(_.message) == Left("5000000000 doesn't fit in Int"),
          from[Long](number("9223372036854775808")).left.map(_.message) ==
            Left("9223372036854775808 doesn't fit in Long")
        )
      },
      test("a number with a fraction is a Left, not a truncated value") {
        assertTrue(
          from[Int](number("3.7")).left.map(_.message) == Left("3.7 isn't a whole number, so can't be read as Int"),
          from[Long](number("1E-2")).left.map(_.message) == Left("0.01 isn't a whole number, so can't be read as Long")
        )
      },
      test("whole numbers at the limits, or written with a zero fraction or an exponent, still decode") {
        assertTrue(
          from[Int](number(Int.MinValue.toString)) == Right(Int.MinValue),
          from[Int](number(Int.MaxValue.toString)) == Right(Int.MaxValue),
          from[Long](number(Long.MinValue.toString)) == Right(Long.MinValue),
          from[Long](number(Long.MaxValue.toString)) == Right(Long.MaxValue),
          from[Byte](number(Byte.MinValue.toString)) == Right(Byte.MinValue),
          from[Short](number(Short.MaxValue.toString)) == Right(Short.MaxValue),
          from[Int](number("42.0")) == Right(42),
          from[Int](number("1E+3")) == Right(1000)
        )
      },
      test("a set reports every value that doesn't fit") {
        val stored = AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(300), BigDecimal("1.5")))
        assertTrue(
          causes(from[Set[Byte]](stored))
            .contains(Set("300 doesn't fit in Byte", "1.5 isn't a whole number, so can't be read as Byte")),
          causes(from[Set[Short]](AttributeValue.NumberSet(Set(BigDecimal(40000), BigDecimal(-40000)))))
            .contains(Set("40000 doesn't fit in Short", "-40000 doesn't fit in Short")),
          causes(from[Set[Long]](AttributeValue.NumberSet(Set(BigDecimal("1E+19"), BigDecimal("0.5"))))).contains(
            Set("1E+19 doesn't fit in Long", "0.5 isn't a whole number, so can't be read as Long")
          ),
          from[Set[Int]](AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(300)))) == Right(Set(1, 300))
        )
      }
    ),
    suite("String")(
      test("decodes AttributeValue.String") {
        assertTrue(from[String](AttributeValue.String("hello")) == Right("hello"))
      },
      test("error on wrong type") {
        assertTrue(from[String](AttributeValue.Number(BigDecimal(1))).isLeft)
      }
    ),
    suite("Instant")(
      test("decodes nine fraction digits, or any other number") {
        val strings = List("2024-01-01T00:00:00.500000000Z", "2024-01-01T00:00:00.5Z", "2024-01-01T00:00:00.500Z")
        assertTrue(
          strings.map(s => from[Instant](AttributeValue.String(s))).distinct ==
            List(Right(Instant.parse("2024-01-01T00:00:00.5Z")))
        )
      },
      test("error on an unparseable string or the wrong type") {
        assertTrue(
          from[Instant](AttributeValue.String("yesterday")).isLeft,
          from[Instant](AttributeValue.Number(BigDecimal(1))).isLeft
        )
      }
    ),
    suite("Boolean")(
      test("decodes AttributeValue.Bool true") {
        assertTrue(from[Boolean](AttributeValue.Bool(true)) == Right(true))
      },
      test("decodes AttributeValue.Bool false") {
        assertTrue(from[Boolean](AttributeValue.Bool(false)) == Right(false))
      },
      test("error on wrong type") {
        assertTrue(from[Boolean](AttributeValue.String("true")).isLeft)
      }
    ),
    suite("Int")(
      test("decodes AttributeValue.Number") {
        assertTrue(from[Int](AttributeValue.Number(BigDecimal(42))) == Right(42))
      },
      test("error on wrong type") {
        assertTrue(from[Int](AttributeValue.String("42")).isLeft)
      }
    ),
    suite("Long")(
      test("decodes AttributeValue.Number") {
        assertTrue(from[Long](AttributeValue.Number(BigDecimal(100L))) == Right(100L))
      },
      test("error on wrong type") {
        assertTrue(from[Long](AttributeValue.String("100")).isLeft)
      }
    ),
    suite("Double")(
      test("decodes AttributeValue.Number") {
        assertTrue(from[Double](AttributeValue.Number(BigDecimal(1.5))) == Right(1.5))
      },
      test("error on wrong type") {
        assertTrue(from[Double](AttributeValue.String("1.5")).isLeft)
      }
    ),
    suite("Float")(
      test("decodes AttributeValue.Number") {
        val result = from[Float](AttributeValue.Number(BigDecimal(1.5)))
        assertTrue(result.isRight)
      },
      test("error on wrong type") {
        assertTrue(from[Float](AttributeValue.String("1.5")).isLeft)
      }
    ),
    suite("Short")(
      test("decodes AttributeValue.Number") {
        assertTrue(from[Short](AttributeValue.Number(BigDecimal(5))) == Right(5.toShort))
      },
      test("error on wrong type") {
        assertTrue(from[Short](AttributeValue.String("5")).isLeft)
      }
    ),
    suite("BigDecimal")(
      test("decodes AttributeValue.Number") {
        assertTrue(from[BigDecimal](AttributeValue.Number(BigDecimal(99))) == Right(BigDecimal(99)))
      },
      test("error on wrong type") {
        assertTrue(from[BigDecimal](AttributeValue.String("99")).isLeft)
      }
    ),
    suite("Binary (Iterable[Byte])")(
      test("decodes AttributeValue.Binary") {
        val bytes = List(1.toByte, 2.toByte)
        assertTrue(from[Iterable[Byte]](AttributeValue.Binary(bytes)).map(_.toList) == Right(bytes))
      },
      test("error on wrong type") {
        assertTrue(from[Iterable[Byte]](AttributeValue.String("x")).isLeft)
      }
    ),
    suite("Byte")(
      test("decodes AttributeValue.Number") {
        assertTrue(from[Byte](AttributeValue.Number(BigDecimal(-42))) == Right((-42).toByte))
      },
      test("decodes a Binary of one byte") {
        assertTrue(from[Byte](AttributeValue.Binary(List(42.toByte))) == Right(42.toByte))
      },
      test("a Binary of any other length is a Left, not its first byte") {
        assertTrue(
          from[Byte](AttributeValue.Binary(List.empty)).left.map(_.message) ==
            Left("a Byte stored as a Binary needs exactly one byte, found 0"),
          from[Byte](AttributeValue.Binary(List[Byte](1, 2))).left.map(_.message) ==
            Left("a Byte stored as a Binary needs exactly one byte, found 2")
        )
      },
      test("error on wrong type") {
        assertTrue(from[Byte](AttributeValue.String("x")).isLeft)
      }
    ),
    suite("each reader is used only for its own type")(
      test("Iterable[Int] reads a list, not a number set") {
        assertTrue(
          from[Iterable[Int]](AttributeValue.List(List(AttributeValue.Number(BigDecimal(1))))).map(_.toList) ==
            Right(List(1))
        )
      },
      test("Iterable[Byte] reads a Binary, and Set[Byte] a NumberSet") {
        assertTrue(
          from[Iterable[Byte]](AttributeValue.Binary(List[Byte](1, 2))).map(_.toList) == Right(List[Byte](1, 2)),
          from[Set[Byte]](AttributeValue.NumberSet(Set(BigDecimal(-1)))) == Right(Set((-1).toByte))
        )
      }
    ),
    suite("BinarySet (Iterable[Iterable[Byte]])")(
      test("decodes AttributeValue.BinarySet") {
        val bs = List(List(1.toByte), List(2.toByte))
        assertTrue(from[Iterable[Iterable[Byte]]](AttributeValue.BinarySet(bs)).isRight)
      },
      test("error on wrong type") {
        assertTrue(from[Iterable[Iterable[Byte]]](AttributeValue.String("x")).isLeft)
      }
    ),
    suite("Set[String]")(
      test("decodes AttributeValue.StringSet") {
        assertTrue(from[Set[String]](AttributeValue.StringSet(Set("a", "b"))) == Right(Set("a", "b")))
      },
      test("error on wrong type") {
        assertTrue(from[Set[String]](AttributeValue.String("a")).isLeft)
      }
    ),
    suite("Set[Int]")(
      test("decodes AttributeValue.NumberSet") {
        assertTrue(from[Set[Int]](AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(2)))) == Right(Set(1, 2)))
      },
      test("error on wrong type") {
        assertTrue(from[Set[Int]](AttributeValue.String("1")).isLeft)
      }
    ),
    suite("Set[Long]")(
      test("decodes AttributeValue.NumberSet") {
        assertTrue(from[Set[Long]](AttributeValue.NumberSet(Set(BigDecimal(1L), BigDecimal(2L)))) == Right(Set(1L, 2L)))
      },
      test("error on wrong type") {
        assertTrue(from[Set[Long]](AttributeValue.String("1")).isLeft)
      }
    ),
    suite("Set[Double]")(
      test("decodes AttributeValue.NumberSet") {
        assertTrue(from[Set[Double]](AttributeValue.NumberSet(Set(BigDecimal(1.0)))).isRight)
      },
      test("error on wrong type") {
        assertTrue(from[Set[Double]](AttributeValue.String("1.0")).isLeft)
      }
    ),
    suite("Set[Float]")(
      test("decodes AttributeValue.NumberSet") {
        assertTrue(from[Set[Float]](AttributeValue.NumberSet(Set(BigDecimal(1.0)))).isRight)
      },
      test("error on wrong type") {
        assertTrue(from[Set[Float]](AttributeValue.String("1.0")).isLeft)
      }
    ),
    suite("Set[Short]")(
      test("decodes AttributeValue.NumberSet") {
        assertTrue(from[Set[Short]](AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal(2)))).isRight)
      },
      test("error on wrong type") {
        assertTrue(from[Set[Short]](AttributeValue.String("1")).isLeft)
      }
    ),
    suite("Set[BigDecimal]")(
      test("decodes AttributeValue.NumberSet") {
        assertTrue(from[Set[BigDecimal]](AttributeValue.NumberSet(Set(BigDecimal(1)))) == Right(Set(BigDecimal(1))))
      },
      test("error on wrong type") {
        assertTrue(from[Set[BigDecimal]](AttributeValue.String("1")).isLeft)
      }
    ),
    suite("Option[A]")(
      test("AttributeValue.Null decodes as None") {
        assertTrue(from[Option[String]](AttributeValue.Null) == Right(None))
      },
      test("non-null value decodes as Some") {
        assertTrue(from[Option[String]](AttributeValue.String("x")) == Right(Some("x")))
      },
      test("wrong type inside Some produces Left") {
        assertTrue(from[Option[Int]](AttributeValue.String("x")).isLeft)
      }
    ),
    suite("Iterable[A]")(
      test("error on non-list type") {
        assertTrue(from[Iterable[Int]](AttributeValue.String("x")).isLeft)
      }
    ),
    suite("AttrMap")(
      test("decodes AttributeValue.Map into AttrMap") {
        val map    = Map(AttributeValue.String("id") -> AttributeValue.String("1"))
        val result = from[AttrMap](AttributeValue.Map(map))
        assertTrue(result.map(_.map.get("id")).contains(Some(AttributeValue.String("1"))))
      },
      test("decodes a JMapView-backed AttributeValue.Map (the shape the codec encoder produces)") {
        val backing = JMapView.hash
          .builder[AttributeValue.String, AttributeValue]
          .addOne(AttributeValue.String("id"), AttributeValue.String("1"))
          .addOne(AttributeValue.String("age"), AttributeValue.Number(BigDecimal(30)))
          .result
        val result  = from[AttrMap](AttributeValue.Map(backing))
        assertTrue(
          result.map(_.map.get("id")).contains(Some(AttributeValue.String("1"))),
          result.map(_.map.get("age")).contains(Some(AttributeValue.Number(BigDecimal(30)))),
          result.map(_.map.size).contains(2),
          // the fast path wraps the unwrapped keys straight into a JMapView, no immutable Map copy
          result.exists(_.map.isInstanceOf[JMapView[_, _]])
        )
      },
      test("error on wrong type") {
        assertTrue(from[AttrMap](AttributeValue.String("x")).isLeft)
      }
    ),
    suite("Map[String, A]")(
      test("error on wrong type for Map[String, String]") {
        assertTrue(from[Map[String, String]](AttributeValue.String("x")).isLeft)
      }
    )
  )
}
