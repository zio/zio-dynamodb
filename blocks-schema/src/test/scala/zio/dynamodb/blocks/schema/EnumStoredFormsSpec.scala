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

import zio.blocks.schema.{ Modifier, NameMapper, Schema }
import zio.blocks.schema.json.DiscriminatorKind
import zio.dynamodb.{ AttributeValue, DynamoDBError }
import zio.test._
import zio.test.Assertion._

// A sealed trait whose cases have no fields is stored as a bare name, and as a Map once any case has fields. The
// later model still reads the bare names.
object EnumStoredFormsSpec extends ZIOSpecDefault {

  object Before {
    sealed trait Payment
    case object Cash     extends Payment
    case object Card     extends Payment
    case object Voucher  extends Payment
    @Modifier.rename("bank") @Modifier.alias("wire")
    case object Transfer extends Payment
    sealed trait Crypto  extends Payment
    case object Bitcoin  extends Crypto
    object Payment {
      implicit val schema: Schema[Payment] = Schema.derived
    }
  }

  object After {
    sealed trait Payment
    case object Cash                                               extends Payment
    final case class Card(number: String)                          extends Payment
    final case class Voucher(code: Option[String], count: Int = 1) extends Payment
    @Modifier.rename("bank") @Modifier.alias("wire")
    case object Transfer                                           extends Payment
    sealed trait Crypto                                            extends Payment
    case object Bitcoin                                            extends Crypto
    object Payment {
      implicit val schema: Schema[Payment] = Schema.derived
    }
  }

  private val field   = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.Field("type"))
  private val none    = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)
  private val key     = DynamoDBCodecDeriver
  private val derives = List("Key" -> key, "Field" -> field, "None" -> none)

  private def before(deriver: DynamoDBCodecDeriver) = Before.Payment.schema.deriving(deriver).derive
  private def after(deriver: DynamoDBCodecDeriver)  = After.Payment.schema.deriving(deriver).derive

  private def readAfter(deriver: DynamoDBCodecDeriver)(
    stored: AttributeValue
  ): Either[DynamoDBError.DecodingError, After.Payment] =
    after(deriver).decoder(stored)

  private def str(s: String): AttributeValue                                    = AttributeValue.String(s)
  private def message(result: Either[DynamoDBError.DecodingError, Any]): String = result.fold(_.message, _.toString)

  private def fieldsAdded(name: String, deriver: DynamoDBCodecDeriver) =
    suite(s"DiscriminatorKind.$name, a case gained its first fields")(
      test("a bare name reads as its case") {
        val stored = List[Before.Payment](Before.Cash, Before.Transfer, Before.Bitcoin).map(before(deriver).encoder)
        assertTrue(
          stored == List(str("Cash"), str("bank"), str("Bitcoin")),
          stored.map(readAfter(deriver)(_)) == List(
            Right(After.Cash),
            Right(After.Transfer),
            Right(After.Bitcoin)
          )
        )
      },
      test("so does an alias")(assertTrue(readAfter(deriver)(str("wire")) == Right(After.Transfer))),
      test("fields added since take their defaults") {
        assertTrue(readAfter(deriver)(str("Voucher")) == Right(After.Voucher(None, 1)))
      },
      test("a required one is reported as missing") {
        val result = readAfter(deriver)(str("Card"))
        assert(result)(isLeft(anything)) && assert(message(result))(containsString("Card") && containsString("number"))
      },
      test("an unknown name fails")(assert(readAfter(deriver)(str("Cheque")))(isLeft(anything))),
      test("what's written doesn't change") {
        val written = after(deriver).encoder(After.Cash)
        assert(written)(isSubtype[AttributeValue.Map](anything))
      }
    )

  def spec = suite("Stored forms of a sealed trait without fields")(
    (derives.map { case (name, deriver) => fieldsAdded(name, deriver) } ++ List(
      test("with withEnumValuesAsStrings(false), whose form never changes, a bare name still fails") {
        val results = derives.map { case (_, d) => readAfter(d.withEnumValuesAsStrings(false))(str("Cash")) }
        assert(results)(forall(isLeft(anything)))
      },
      test("a case name mapper applies to the bare name") {
        val snake = key.withCaseNameMapper(NameMapper.SnakeCase)
        assertTrue(readAfter(snake)(before(snake).encoder(Before.Bitcoin)) == Right(After.Bitcoin))
      }
    )): _*
  )
}
