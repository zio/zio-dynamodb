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

// With DiscriminatorKind.None, a case without fields declared first must not read the other cases' items.
object NoDiscriminatorCasesSpec extends ZIOSpecDefault {

  sealed trait Payment
  case object Cash                     extends Payment
  final case class Card(last4: String) extends Payment
  case object Voucher                  extends Payment
  object Payment { implicit val schema: Schema[Payment] = Schema.derived }

  private val none   = DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)
  private val codecs = List(
    Schema1Compat.ReadNewWriteNew,
    Schema1Compat.ReadBothWriteOld,
    Schema1Compat.ReadBothWriteNew
  ).map(mode => Payment.schema.deriving(none.withSchema1EnumCompatibility(mode)).derive)

  private def map(name: String, av: AttributeValue): AttributeValue =
    AttributeValue.Map(Map(AttributeValue.String(name) -> av))

  def spec = suite("DiscriminatorKind.None, a case without fields declared first")(
    test("a case with fields reads back as itself") {
      val card = map("last4", AttributeValue.String("1234"))
      assertTrue(
        codecs.map(_.encoder(Card("1234"))).forall(_ == card),
        codecs.map(_.decoder(card)).forall(_ == Right(Card("1234")))
      )
    },
    test("an empty Map reads as the first case without fields") {
      assertTrue(codecs.map(_.decoder(AttributeValue.Map.empty)).forall(_ == Right(Cash)))
    },
    test("a Map that fits no case with fields is an error") {
      val results = codecs.map(_.decoder(map("last4", AttributeValue.Bool(true))))
      assertTrue(results.forall(_.isLeft))
    }
  )
}
