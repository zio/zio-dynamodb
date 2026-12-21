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

  private def message[A: Schema](stored: AttributeValue, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive.decoder(stored).left.toOption.map(_.message)

  private def causes[A: Schema](stored: AttributeValue, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver) =
    Schema[A].deriving(deriver).derive.decoder(stored).left.toOption.map(_.causes.map(_.message).toList)

  private def map(entries: (String, AttributeValue)*): AttributeValue =
    AttributeValue.Map(entries.map { case (k, v) => AttributeValue.String(k) -> v }.toMap)

  private def list(items: AttributeValue*): AttributeValue = AttributeValue.List(items.toList)
  private def str(s: String): AttributeValue               = AttributeValue.String(s)
  private def num(n: Int): AttributeValue                  = AttributeValue.Number(BigDecimal(n))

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
      test("a tuple's element is named by its index") {
        assertTrue(
          message[Pair](map("pair" -> list(str("x"), str("a"))))
            .contains("field 'pair[0]': expected Number, found String")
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
        assertTrue(message[BigInt](AttributeValue.String("1")).contains("expected Number, found String"))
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
            .contains("a Byte stored as a Binary needs exactly one byte, found 2")
        )
      },
      test("Year") {
        val compatible = DynamoDBCodecDeriver.withSchema1YearCompatibility(Schema1Compat.ReadBothWriteNew)
        assertTrue(
          message[Year](AttributeValue.String("2026")).contains("expected Number, found String"),
          message[Year](AttributeValue.Bool(true), compatible).contains("expected Number or String, found Boolean"),
          message[Year](AttributeValue.String("soon"), compatible).contains("'soon' isn't a valid Year")
        )
      }
    )
  )
}
