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

import zio.blocks.schema.Schema
import zio.blocks.schema.json.DiscriminatorKind
import zio.dynamodb.AttributeValue
import zio.test._

import java.time.{ LocalDate, Year }

object HighLevelDecodingErrorsSpec extends ZIOSpecDefault {

  final case class Address(street: String, city: String)
  object Address { implicit val schema: Schema[Address] = Schema.derived }

  sealed trait Payment
  object Payment {
    final case class Card(number: String) extends Payment
    final case class Cash(amount: Int)    extends Payment
    implicit val schema: Schema[Payment] = Schema.derived
  }

  final case class Customer(
    id: String,
    name: String,
    age: Int,
    address: Address,
    tags: List[Int],
    scores: Map[String, Int],
    payment: Payment,
    pairs: Map[Int, String]
  )
  object Customer { implicit val schema: Schema[Customer] = Schema.derived }

  final case class Paid(payment: Payment)
  object Paid { implicit val schema: Schema[Paid] = Schema.derived }

  final case class Located(address: Address)
  object Located { implicit val schema: Schema[Located] = Schema.derived }

  final case class Pair(pair: (Int, String))
  object Pair { implicit val schema: Schema[Pair] = Schema.derived }

  final case class Triple(triple: (Int, String, Boolean))
  object Triple { implicit val schema: Schema[Triple] = Schema.derived }

  final case class Counts(small: Short, big: Long, ids: Set[Int])
  object Counts { implicit val schema: Schema[Counts] = Schema.derived }

  final case class Bytes(bytes: List[Byte])
  object Bytes { implicit val schema: Schema[Bytes] = Schema.derived }

  private def message[A: Schema](stored: AttributeValue, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive.decoder(stored).left.toOption.map(_.message)

  private def causes[A: Schema](stored: AttributeValue, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive.decoder(stored).left.toOption.map(_.causes.map(_.message).toList)

  private def map(entries: (String, AttributeValue)*): AttributeValue =
    AttributeValue.Map(entries.map { case (k, v) => AttributeValue.String(k) -> v }.toMap)

  private def list(items: AttributeValue*): AttributeValue = AttributeValue.List(items.toList)
  private def str(s: String): AttributeValue               = AttributeValue.String(s)
  private def num(n: Int): AttributeValue                  = AttributeValue.Number(BigDecimal(n))
  private def num(n: String): AttributeValue               = AttributeValue.Number(BigDecimal(n))
  private def bool(b: Boolean): AttributeValue             = AttributeValue.Bool(b)
  private val binary: AttributeValue                       = AttributeValue.Binary(Array[Byte](1))

  private val tupleCompatible = DynamoDBCodecDeriver.withSchema1TupleCompatibility(Schema1Compat.ReadBothWriteNew)

  def spec = suite("High-Level decoding errors")(
    suite("say where in the stored item each problem is")(
      test("every problem in a whole model, each with its path") {
        val stored = map(
          "id"      -> str("c1"),
          "age"     -> str("x"),
          "address" -> map("city" -> num(1)),
          "tags"    -> list(num(1), str("x")),
          "scores"  -> map("b" -> str("x")),
          "payment" -> map("Card" -> map("number" -> num(5))),
          "pairs"   -> list(list(num(1), str("a")), list(str("k"), str("b")))
        )
        assertTrue(
          causes[Customer](stored).contains(
            List(
              "missing field 'name'",
              "field 'age': expected Number, found String",
              "missing field 'address.street'",
              "field 'address.city': expected String, found Number",
              "field 'tags[1]': expected Number, found String",
              "field 'scores.b': expected Number, found String",
              "field 'payment.Card.number': expected String, found Number",
              "field 'pairs[1][0]': expected Number, found String"
            )
          )
        )
      },
      test("an unknown field, when extra fields are rejected") {
        val stored = map("address" -> map("street" -> str("1 Main St"), "city" -> str("London"), "x" -> num(1)))
        assertTrue(
          message[Located](stored, DynamoDBCodecDeriver.withRejectExtraFields(true))
            .contains("field 'address.x': unknown field")
        )
      },
      test("a variant stored as a Map needs exactly one entry") {
        assertTrue(
          message[Paid](
            map("payment" -> map("Card" -> map("number" -> str("4111")), "Cash" -> map("amount" -> num(5))))
          )
            .contains("field 'payment': a variant is stored as a Map with one entry, found 2 entries"),
          message[Paid](map("payment" -> map()))
            .contains("field 'payment': a variant is stored as a Map with one entry, found an empty Map")
        )
      },
      test("a variant with a discriminator field reports it at that field's path") {
        val deriver = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.Field("type"))
        assertTrue(
          message[Paid](map("payment" -> map("number" -> str("4111"))), deriver)
            .contains("missing field 'payment.type'"),
          message[Paid](map("payment" -> map("type" -> str("Cheque"))), deriver)
            .contains("field 'payment.type': unknown case 'Cheque'"),
          message[Paid](map("payment" -> map("type" -> num(1))), deriver)
            .contains("field 'payment.type': expected String, found Number")
        )
      },
      test("every bad element of a list, entry of a map, and both halves of a stored pair") {
        val stored = map(
          "id"      -> str("c1"),
          "name"    -> str("Ann"),
          "age"     -> num(30),
          "address" -> map("street" -> str("1 Main St"), "city" -> str("London")),
          "tags"    -> list(str("x"), num(2), str("y")),
          "scores"  -> map("a" -> str("x"), "b" -> num(1), "c" -> str("y")),
          "payment" -> map("Cash" -> map("amount" -> num(5))),
          "pairs"   -> list(list(str("k"), num(1)))
        )
        assertTrue(
          causes[Customer](stored)
            .map(_.toSet)
            .contains(
              Set(
                "field 'tags[0]': expected Number, found String",
                "field 'tags[2]': expected Number, found String",
                "field 'scores.a': expected Number, found String",
                "field 'scores.c': expected Number, found String",
                "field 'pairs[0][0]': expected Number, found String",
                "field 'pairs[0][1]': expected String, found Number"
              )
            )
        )
      },
      test("every integer that doesn't fit, in fields and in a set") {
        val stored = map(
          "small" -> num(40000),
          "big"   -> num("1.5"),
          "ids"   -> AttributeValue.NumberSet(Set(BigDecimal(1), BigDecimal("5000000000"), BigDecimal("-5000000000")))
        )
        assertTrue(
          causes[Counts](stored)
            .map(_.toSet)
            .contains(
              Set(
                "field 'small': 40000 doesn't fit in Short",
                "field 'big': 1.5 isn't a whole number, so can't be read as Long",
                "field 'ids': 5000000000 doesn't fit in Int",
                "field 'ids': -5000000000 doesn't fit in Int"
              )
            )
        )
      },
      test("a tuple's element is named by its index") {
        assertTrue(
          causes[Pair](map("pair" -> list(str("x"), num(1)))).contains(
            List("field 'pair[0]': expected Number, found String", "field 'pair[1]': expected String, found Number")
          )
        )
      },
      test("a tuple stored with the wrong number of elements") {
        assertTrue(
          message[Pair](map("pair" -> list(num(1)))).contains("field 'pair': expected a List of 2 elements, found 1"),
          causes[Pair](map("pair" -> list(str("x"), str("a"), str("b")))).contains(
            List(
              "field 'pair[0]': expected Number, found String",
              "field 'pair': expected a List of 2 elements, found 3"
            )
          )
        )
      },
      test("Json and DynamicValue name the path of every value they can't read") {
        val stored = map("a" -> list(num(1), binary), "b" -> binary)
        assertTrue(
          DynamoDBCodecDeriver.jsonAVCodec
            .decoder(stored)
            .left
            .toOption
            .map(_.causes.map(_.message).toSet)
            .contains(
              Set("field 'a[1]': a Binary can't be read as Json", "field 'b': a Binary can't be read as Json")
            ),
          DynamoDBCodecDeriver.dynamicValueCodec
            .decoder(stored)
            .left
            .toOption
            .map(_.causes.map(_.message).toSet)
            .contains(
              Set(
                "field 'a[1]': a Binary can't be read as a DynamicValue",
                "field 'b': a Binary can't be read as a DynamicValue"
              )
            )
        )
      },
      test("a stored value of the wrong shape says what was expected") {
        assertTrue(
          message[Customer](str("x")).contains("expected Map, found String"),
          message[Located](map("address" -> list())).contains("field 'address': expected Map, found List")
        )
      }
    ),
    suite("values only the High-Level API reads")(
      test("BigInt") {
        assertTrue(
          message[BigInt](AttributeValue.String("1")).contains("expected Number, found String"),
          message[BigInt](num("1.5")).contains("1.5 isn't a whole number, so can't be read as BigInt"),
          Schema[BigInt].deriving(DynamoDBCodecDeriver).derive.decoder(num("1E+20")).contains(BigInt(10).pow(20))
        )
      },
      test("Char") {
        assertTrue(
          message[Char](AttributeValue.Number(1)).contains("expected String, found Number"),
          message[Char](AttributeValue.String("ab")).contains("a Char is stored as a String of one character, found 2")
        )
      },
      test("Unit") {
        assertTrue(
          message[Unit](AttributeValue.String("x")).contains("expected Map, found String"),
          message[Unit](AttributeValue.Map(Map(AttributeValue.String("a") -> AttributeValue.Null)))
            .contains("a Unit is stored as an empty Map, found a Map with entries")
        )
      },
      test("a value stored as text names its Scala type when it doesn't parse") {
        assertTrue(
          message[LocalDate](AttributeValue.String("someday")).contains("'someday' isn't a valid LocalDate"),
          message[LocalDate](AttributeValue.Number(1)).contains("expected String, found Number")
        )
      }
    ),
    suite("values read differently in the 2.x-compatible modes")(
      test("Byte") {
        val compatible = DynamoDBCodecDeriver.withSchema1ByteCompatibility(Schema1Compat.ReadBothWriteNew)
        assertTrue(
          message[Byte](AttributeValue.String("1")).contains("expected Number, found String"),
          message[Byte](AttributeValue.String("1"), compatible).contains("expected Number or Binary, found String"),
          message[Byte](AttributeValue.Binary(Array[Byte](1, 2)), compatible)
            .contains("a Byte stored as a Binary needs exactly one byte, found 2"),
          message[Byte](num(300)).contains("300 doesn't fit in Byte"),
          message[Byte](num(300), compatible).contains("300 doesn't fit in Byte")
        )
      },
      test("a byte sequence stored as a List of Numbers reports every byte that doesn't fit") {
        val compatible = DynamoDBCodecDeriver.withSchema1ByteSequenceCompatibility(Schema1Compat.ReadBothWriteNew)
        assertTrue(
          causes[Bytes](map("bytes" -> list(num(1), num(300), num("1.5"))), compatible).contains(
            List(
              "field 'bytes[1]': 300 doesn't fit in Byte",
              "field 'bytes[2]': 1.5 isn't a whole number, so can't be read as Byte"
            )
          )
        )
      },
      test("a tuple in the current format keeps its element indexes") {
        assertTrue(
          causes[Pair](map("pair" -> list(str("x"), num(1))), tupleCompatible).contains(
            List("field 'pair[0]': expected Number, found String", "field 'pair[1]': expected String, found Number")
          ),
          causes[Triple](map("triple" -> list(str("x"), str("a"), str("y"))), tupleCompatible).contains(
            List(
              "field 'triple[0]': expected Number, found String",
              "field 'triple[2]': expected Boolean, found String"
            )
          )
        )
      },
      test("a tuple in the 2.x nested-pair format is still read, and its errors have no index") {
        assertTrue(
          Schema[Triple]
            .deriving(tupleCompatible)
            .derive
            .decoder(map("triple" -> list(list(num(1), str("a")), bool(true))))
            .contains(Triple((1, "a", true))),
          causes[Triple](map("triple" -> list(list(str("x"), str("a")), str("y"))), tupleCompatible).contains(
            List("field 'triple': expected Boolean, found String", "field 'triple': expected Number, found String")
          )
        )
      },
      test("Year") {
        val compatible = DynamoDBCodecDeriver.withSchema1YearCompatibility(Schema1Compat.ReadBothWriteNew)
        assertTrue(
          message[Year](AttributeValue.String("2026")).contains("expected Number, found String"),
          message[Year](AttributeValue.Bool(true), compatible).contains("expected Number or String, found Boolean"),
          message[Year](AttributeValue.String("soon"), compatible).contains("'soon' isn't a valid Year"),
          message[Year](num("10000000000")).contains("10000000000 doesn't fit in Year"),
          message[Year](num("1000000000"), compatible).contains("1000000000 doesn't fit in Year")
        )
      }
    )
  )
}
