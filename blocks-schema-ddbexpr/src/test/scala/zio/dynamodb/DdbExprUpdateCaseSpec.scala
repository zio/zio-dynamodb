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

import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ Problem, UnsupportedOperation }
import zio.dynamodb.UpdateExpression.Action
import zio.blocks.schema.json.DiscriminatorKind
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps
import zio.test._
import zio.test.Assertion._

object DdbExprUpdateCaseSpec extends ZIOSpecDefault {

  sealed trait Payment
  final case class Cash(note: String)   extends Payment
  final case class Card(number: String) extends Payment
  sealed trait Online                   extends Payment
  final case class Wallet(user: String) extends Online
  object Payment { implicit val schema: Schema[Payment] = Schema.derived }

  final case class Doc(
    n: Int,
    payment: Payment,
    payments: List[Payment],
    maybe: Option[Int],
    maybes: List[Option[Int]],
    byKey: Map[String, Option[Int]],
    nested: List[Option[Option[Int]]]
  )
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]                 = Schema.derived
    val n: Lens[Doc, Int]                            = $(_.n)
    val payment: Lens[Doc, Payment]                  = $(_.payment)
    val card: Optional[Doc, Card]                    = $(_.payment.when[Card])
    val number: Optional[Doc, String]                = $(_.payment.when[Card].number)
    val online: Optional[Doc, Online]                = $(_.payment.when[Online])
    val wallet: Optional[Doc, Wallet]                = $(_.payment.when[Online].when[Wallet])
    def cardAt(i: Int): Optional[Doc, Card]          = $(_.payments.at(i).when[Card])
    def paymentAt(i: Int): Optional[Doc, Payment]    = $(_.payments.at(i))
    val maybe: Optional[Doc, Int]                    = $(_.maybe.when[Some[Int]].value)
    def maybeAt(i: Int): Optional[Doc, Int]          = $(_.maybes.at(i).when[Some[Int]].value)
    def byKeyAt(k: String): Optional[Doc, Int]       = $(_.byKey.atKey(k).when[Some[Int]].value)
    val wholeMaybe: Lens[Doc, Option[Int]]           = $(_.maybe)
    def nestedAt(i: Int): Optional[Doc, Option[Int]] = $(_.nested.at(i).when[Some[Option[Int]]].value)
  }

  private val codec = Doc.schema.deriving(DynamoDBCodecDeriver).derive

  private def problems(update: DdbUpdateExpr[Doc], codec: DynamoDBCodec[Doc] = codec): List[Problem] =
    (DdbUpdateExprInterpreter.toAction(update, codec) match {
      case Action.Actions(all) => all.toList
      case single              => List(single)
    }).collect { case Action.Failure(all) => all }.flatten

  private def refused(name: String, update: DdbUpdateExpr[Doc], path: String) =
    test(s"$name at $path fails") {
      assert(problems(update))(hasSize(equalTo(1))) &&
      assert(problems(update))(
        forall(
          isSubtype[UnsupportedOperation](
            hasField("message", _.message, containsString(s"'$path'") && containsString(name))
          )
        )
      )
    }

  def spec = suite("High-Level updates of one case of a sealed trait")(
    refused("set", Doc.card.set(Card("1")), "payment.Card"),
    refused("set", Doc.card.set(Doc.cardAt(0)), "payment.Card"),
    refused("set", Doc.cardAt(0).set(Card("1")), "payments[0].Card"),
    refused("set", Doc.wallet.set(Wallet("a")), "payment.Wallet"),
    refused("setIfNotExists", Doc.card.setIfNotExists(Card("1")), "payment.Card"),
    refused("remove", Doc.card.remove, "payment.Card"),
    test("every refused update is reported") {
      assert(problems(Doc.card.set(Card("1")) + Doc.n.set(2) + Doc.cardAt(1).remove))(hasSize(equalTo(2)))
    },
    test("the whole value, a nested sealed trait and a field inside a case are allowed") {
      assert(
        problems(Doc.payment.set(Card("1"): Payment)) ++ problems(Doc.online.set(Wallet("a"): Online)) ++
          problems(Doc.paymentAt(0).set(Doc.payment)) ++ problems(Doc.paymentAt(0).remove) ++
          problems(Doc.number.set("1")) ++ problems(Doc.number.remove)
      )(isEmpty)
    },
    test("a case is allowed with a discriminator field, where setting it replaces the other case") {
      val field =
        Doc.schema.deriving(DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.Field("kind"))).derive
      assert(DdbUpdateExprInterpreter.toAction(Doc.card.set(Card("1")), field))(
        equalTo(DdbUpdateExprInterpreter.toAction(Doc.payment.set(Card("1"): Payment), field))
      )
    },
    suite("copying the value inside an Option")(
      refused("None", Doc.n.set(Doc.maybeAt(0)), "maybes[0]"),
      refused("None", Doc.n.set(Doc.byKeyAt("a")), "byKey.a"),
      test("is allowed from a field, where None is left out, and to another Option") {
        assert(
          problems(Doc.n.set(Doc.maybe)) ++ problems(Doc.maybeAt(1).set(Doc.maybeAt(0))) ++
            problems(Doc.maybe.set(Doc.maybeAt(0))) ++ problems(Doc.wholeMaybe.set(Doc.nestedAt(0)))
        )(isEmpty)
      }
    )
  )
}
