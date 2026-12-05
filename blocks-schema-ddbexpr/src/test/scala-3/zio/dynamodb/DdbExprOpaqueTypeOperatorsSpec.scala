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

import zio.blocks.maybe.Maybe
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.UpdateExpression.Action
import zio.dynamodb.UpdateExpression.SetOperand
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprInterpreter, DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.test._
import zio.test.Assertion._

import java.time.Instant

// Opaque types with no `given Schema`: the record's derived schema sees through them, so the
// DynamoDB-specific operators (`between`, `in`, `set`, `add`, `appendList`, ...) need nothing more.
// Defined at file scope to avoid macro circular init with CompanionOptics.
opaque type Sku = String
object Sku:
  def apply(s: String): Sku = s

opaque type Qty = Int
object Qty:
  def apply(n: Int): Qty = n

opaque type Label = String
object Label:
  def apply(s: String): Label = s

case class Stock(sku: Sku, qty: Qty, labels: Set[Label], history: List[Qty], bySite: Map[String, Qty]) derives Schema
object Stock extends CompanionOptics[Stock]:
  val sku: Lens[Stock, Sku]                 = $(_.sku)
  val qty: Lens[Stock, Qty]                 = $(_.qty)
  val labels: Lens[Stock, Set[Label]]       = $(_.labels)
  val history: Lens[Stock, List[Qty]]       = $(_.history)
  val bySite: Lens[Stock, Map[String, Qty]] = $(_.bySite)

opaque type Rank = Byte
object Rank:
  def apply(n: Byte): Rank = n

case class Ranked(rank: Rank) derives Schema
object Ranked extends CompanionOptics[Ranked]:
  val rank: Lens[Ranked, Rank] = $(_.rank)

opaque type CreatedAt = Instant
object CreatedAt:
  def apply(i: Instant): CreatedAt = i

case class Posted(at: CreatedAt) derives Schema
object Posted extends CompanionOptics[Posted]:
  val at: Lens[Posted, CreatedAt] = $(_.at)

case class Scored(score: Maybe[Byte]) derives Schema
object Scored extends CompanionOptics[Scored]:
  val score: Lens[Scored, Maybe[Byte]] = $(_.score)

object DdbExprOpaqueTypeOperatorsSpec extends ZIOSpecDefault {

  private val codec = summon[Schema[Stock]].deriving(DynamoDBCodecDeriver).derive

  private def condition(
    expr: DdbExpr[Stock, Boolean]
  ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Stock]] =
    DdbExprInterpreter.toConditionExpression(expr, codec)

  private def action(u: DdbUpdateExpr[Stock]): Action[Stock] = DdbUpdateExprInterpreter.toAction(u, codec)

  private def num(n: Int): AttributeValue = AttributeValue.Number(BigDecimal(n))

  private val five: AttributeValue            = num(5)
  private val labelX: AttributeValue          = AttributeValue.String("x")
  private val labelSet: AttributeValue        = AttributeValue.StringSet(Set("x"))
  private val historyOne: AttributeValue.List = AttributeValue.List(List(num(1)))

  private def setOperand(operand: Assertion[SetOperand[_]]): Assertion[Action[Stock]] =
    isSubtype[Action.SetAction[_, _]](hasField[Action.SetAction[_, _], SetOperand[_]]("operand", _.operand, operand))

  def spec = suite("DdbExpr - High-Level operators on Scala 3 opaque type fields with no given Schema")(
    suite("conditions")(
      test("between encodes both bounds as the underlying Number") {
        assert(condition(Stock.qty.between(Qty(1), Qty(5))))(
          isRight(
            isSubtype[ConditionExpression.Between[_]](
              hasField[ConditionExpression.Between[_], AttributeValue]("minValue", _.minValue, equalTo(num(1))) &&
                hasField[ConditionExpression.Between[_], AttributeValue]("maxValue", _.maxValue, equalTo(five))
            )
          )
        )
      },
      test("between accepts an opaque type over Instant") {
        val posted = summon[Schema[Posted]].deriving(DynamoDBCodecDeriver).derive
        val epoch  = CreatedAt(Instant.EPOCH)
        assert(DdbExprInterpreter.toConditionExpression(Posted.at.between(epoch, epoch), posted))(
          isRight(isSubtype[ConditionExpression.Between[_]](anything))
        )
      },
      test("in encodes the values as the underlying String") {
        assert(condition(Stock.sku.in(Sku("a"), Sku("b"))))(
          isRight(
            isSubtype[ConditionExpression.In[_]](
              hasField[ConditionExpression.In[_], Set[AttributeValue]](
                "values",
                _.values,
                equalTo(Set[AttributeValue](AttributeValue.String("a"), AttributeValue.String("b")))
              )
            )
          )
        )
      },
      test("inSet encodes the values as the underlying String") {
        assert(condition(Stock.sku.inSet(Set(Sku("a")))))(
          isRight(
            isSubtype[ConditionExpression.In[_]](
              hasField[ConditionExpression.In[_], Set[AttributeValue]](
                "values",
                _.values,
                equalTo(Set[AttributeValue](AttributeValue.String("a")))
              )
            )
          )
        )
      },
      test("size applies to a list and a map of an opaque type") {
        assert(condition(Stock.history.size > 0 && Stock.bySite.size > 0))(isRight(anything))
      },
      test("containsElement encodes the element as the underlying String") {
        assert(condition(Stock.labels.containsElement(Label("x"))))(
          isRight(
            isSubtype[ConditionExpression.Contains[_]](
              hasField[ConditionExpression.Contains[_], AttributeValue]("value", _.value, equalTo(labelX))
            )
          )
        )
      }
    ),
    suite("updates")(
      test("set encodes the value as the underlying Number") {
        assert(action(Stock.qty.set(Qty(5))))(
          setOperand(isSubtype[SetOperand.ValueOperand[_]](hasField("value", _.value, equalTo(five))))
        )
      },
      test("setIfNotExists encodes the value as the underlying String") {
        assert(action(Stock.sku.setIfNotExists(Sku("A-1"))))(
          setOperand(
            isSubtype[SetOperand.IfNotExists[_]](
              hasField("value", _.value, equalTo(AttributeValue.String("A-1")))
            )
          )
        )
      },
      test("increment encodes the delta as the underlying Number") {
        assert(action(Stock.qty.increment(Qty(5))))(
          setOperand(
            isSubtype[SetOperand.Plus[_]](
              hasField(
                "right",
                _.right,
                isSubtype[SetOperand.ValueOperand[_]](hasField("value", _.value, equalTo(five)))
              )
            )
          )
        )
      },
      test("decrement encodes the delta as the underlying Number") {
        assert(action(Stock.qty.decrement(Qty(5))))(
          setOperand(
            isSubtype[SetOperand.Minus[_]](
              hasField(
                "right",
                _.right,
                isSubtype[SetOperand.ValueOperand[_]](hasField("value", _.value, equalTo(five)))
              )
            )
          )
        )
      },
      test("add encodes the value as the underlying Number") {
        assert(action(Stock.qty.add(Qty(5))))(
          isSubtype[Action.AddAction[_]](hasField("value", _.value, equalTo(five)))
        )
      },
      test("addSet encodes the set as a StringSet") {
        assert(action(Stock.labels.addSet(Set(Label("x")))))(
          isSubtype[Action.AddAction[_]](hasField("value", _.value, equalTo(labelSet)))
        )
      },
      test("deleteFromSet encodes the set as a StringSet") {
        assert(action(Stock.labels.deleteFromSet(Set(Label("x")))))(
          isSubtype[Action.DeleteAction[_]](hasField("value", _.value, equalTo(labelSet)))
        )
      },
      test("appendList encodes the items as the underlying Number") {
        assert(action(Stock.history.appendList(Seq(Qty(1)))))(
          setOperand(isSubtype[SetOperand.ListAppend[_]](hasField("list", _.list, equalTo(historyOne))))
        )
      },
      test("prependList encodes the items as the underlying Number") {
        assert(action(Stock.history.prependList(Seq(Qty(1)))))(
          setOperand(isSubtype[SetOperand.ListPrepend[_]](hasField("list", _.list, equalTo(historyOne))))
        )
      },
      test("remove(index) on a list of an opaque type") {
        assert(action(Stock.history.remove(0)))(isSubtype[Action.RemoveAction[_]](anything))
      }
    ),
    suite("ordering under 2.x byte compatibility")(
      test("ordering on an opaque type over Byte stored as Binary fails; equality doesn't") {
        val legacy                                                                                               = summon[Schema[Ranked]]
          .deriving(DynamoDBCodecDeriver.withSchema1ByteCompatibility(Schema1Compat.ReadBothWriteOld))
          .derive
        def interpret(e: DdbExpr[Ranked, Boolean])                                                               = DdbExprInterpreter.toConditionExpression(e, legacy)
        val unorderable: Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Ranked]]] =
          isRight(
            isSubtype[ConditionExpression.Failure[_]](
              hasField("message", _.problem.message, containsString("'rank' stores a number as Binary"))
            )
          )
        // Field-to-field forms and between: ZIO Blocks' literal comparisons on an opaque type still need a given here.
        assert(interpret(Ranked.rank < Ranked.rank))(unorderable) &&
        assert(interpret(Ranked.rank >= Ranked.rank))(unorderable) &&
        assert(interpret(Ranked.rank.between(Rank(0.toByte), Rank(1.toByte))))(unorderable) &&
        assert(interpret(Ranked.rank === Ranked.rank))(isRight(isSubtype[ConditionExpression.Equals[_]](anything)))
      },
      test("ordering on a Maybe[Byte] stored as Binary fails; equality doesn't") {
        val legacy                                                                                               = summon[Schema[Scored]]
          .deriving(DynamoDBCodecDeriver.withSchema1ByteCompatibility(Schema1Compat.ReadBothWriteOld))
          .derive
        def interpret(e: DdbExpr[Scored, Boolean])                                                               = DdbExprInterpreter.toConditionExpression(e, legacy)
        val unorderable: Assertion[Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Scored]]] =
          isRight(
            isSubtype[ConditionExpression.Failure[_]](
              hasField("message", _.problem.message, containsString("'score' stores a number as Binary"))
            )
          )
        assert(interpret(Scored.score > Maybe.present(0.toByte)))(unorderable) &&
        assert(interpret(Scored.score < Scored.score))(unorderable) &&
        assert(interpret(Scored.score === Scored.score))(isRight(isSubtype[ConditionExpression.Equals[_]](anything)))
      }
    )
  )
}
