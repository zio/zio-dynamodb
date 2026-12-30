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
import zio.dynamodb.blocks.schema.{ DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprInterpreter, DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticDdbExprOps, OpticUpdateOps, SchemaExprBoolBridge }
import zio.test._
import zio.test.Assertion._

object DdbExprNoneSpec extends ZIOSpecDefault {

  final case class Address(city: Option[String])
  object Address {
    implicit val schema: Schema[Address] = Schema.derived
  }

  final case class Order(
    id: String,
    note: Option[String],
    address: Address,
    notes: List[Option[String]],
    labels: Map[String, Option[String]]
  )
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order]                      = Schema.derived
    val note: Lens[Order, Option[String]]                   = $(_.note)
    val city: Lens[Order, Option[String]]                   = $(_.address.city)
    def noteAt(i: Int): Optional[Order, Option[String]]     = $(_.notes.at(i))
    def labelAt(k: String): Optional[Order, Option[String]] = $(_.labels.atKey(k))
  }

  private val codec = Order.schema.deriving(DynamoDBCodecDeriver).derive

  private def interpret(
    expr: DdbExpr[Order, Boolean]
  ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Order]] =
    DdbExprInterpreter.toConditionExpression(expr, codec)

  private def path(p: ProjectionExpression[Order, Any]) = ConditionExpression.Operand.ProjectionExpressionOperand(p)
  private def value(av: AttributeValue)                 = ConditionExpression.Operand.ValueOperand[Order](av)

  // A missing attribute, or NULL.
  private def isNone(p: ProjectionExpression[Order, Any]): ConditionExpression[Order] =
    ConditionExpression.Or(
      ConditionExpression.AttributeNotExists(p),
      ConditionExpression.Equals(path(p), value(AttributeValue.Null))
    )

  private val note: ProjectionExpression[Order, Any] =
    ProjectionExpression.$("note").asInstanceOf[ProjectionExpression[Order, Any]]
  private val city: ProjectionExpression[Order, Any] =
    ProjectionExpression.$("address.city").asInstanceOf[ProjectionExpression[Order, Any]]

  private def action(
    update: DdbUpdateExpr[Order],
    deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver
  ): UpdateExpression.Action[Order] =
    DdbUpdateExprInterpreter.toAction(update, Order.schema.deriving(deriver).derive)

  private def setNull(p: ProjectionExpression[Order, Any]): UpdateExpression.Action[Order] =
    UpdateExpression.Action.SetAction(p, UpdateExpression.SetOperand.ValueOperand(AttributeValue.Null))

  private val noteAt0: ProjectionExpression[Order, Any] =
    ProjectionExpression.ListElement(ProjectionExpression.$("notes"), 0).asInstanceOf[ProjectionExpression[Order, Any]]
  private val labelK: ProjectionExpression[Order, Any]  =
    ProjectionExpression.$("labels.k").asInstanceOf[ProjectionExpression[Order, Any]]

  def spec = suite("None in High-Level expressions")(conditions, updates)

  private lazy val updates = suite("set(None)")(
    test("removes a record field put leaves out when it's None") {
      assert(action(Order.note.set(None)))(equalTo(UpdateExpression.Action.RemoveAction(note))) &&
      assert(action(Order.city.set(None)))(equalTo(UpdateExpression.Action.RemoveAction(city)))
    },
    test("writes NULL under withSchema1NoneCompatibility(ReadBothWriteOld), as 2.x did") {
      val deriver = DynamoDBCodecDeriver.withSchema1NoneCompatibility(Schema1Compat.ReadBothWriteOld)
      assert(action(Order.note.set(None), deriver))(equalTo(setNull(note)))
    },
    test("writes NULL when put writes None as NULL too") {
      assert(action(Order.note.set(None), DynamoDBCodecDeriver.withTransientNone(false)))(equalTo(setNull(note))) &&
      assert(action(Order.note.set(None), DynamoDBCodecDeriver.withRequireOptionFields(true)))(equalTo(setNull(note)))
    },
    test("writes NULL for a list element or a map value, which put stores as NULL") {
      assert(action(Order.noteAt(0).set(None)))(equalTo(setNull(noteAt0))) &&
      assert(action(Order.labelAt("k").set(None)))(equalTo(setNull(labelK)))
    },
    test("sets a value as before") {
      assert(action(Order.note.set(Some("x"))))(
        equalTo(
          UpdateExpression.Action.SetAction(note, UpdateExpression.SetOperand.ValueOperand(AttributeValue.String("x")))
        )
      )
    }
  )

  private lazy val conditions = suite("comparisons with None")(
    test("=== None matches a missing attribute or NULL") {
      assert(interpret(Order.note === None))(isRight(equalTo(isNone(note))))
    },
    test("!= None matches an attribute that is present and not NULL") {
      assert(interpret(Order.note != None))(isRight(equalTo(ConditionExpression.Not(isNone(note)))))
    },
    test("a comparison with Some(...) is unchanged") {
      assert(interpret(Order.note === Some("a")))(
        isRight(equalTo(ConditionExpression.Equals(path(note), value(AttributeValue.String("a")))))
      )
    },
    test("in with None and other values matches those values, a missing attribute or NULL") {
      assert(interpret(Order.note.in(None, Some("a"))))(
        isRight(
          equalTo(
            ConditionExpression.Or(
              ConditionExpression.In(path(note), Set[AttributeValue](AttributeValue.String("a"))),
              isNone(note)
            )
          )
        )
      )
    },
    test("in with only None is the same as === None") {
      assert(interpret(Order.note.in(None)))(isRight(equalTo(isNone(note)))) &&
      assert(interpret(Order.note.inSet(Set(None))))(isRight(equalTo(isNone(note))))
    },
    test("a nested Option field") {
      assert(interpret(Order.city === None))(isRight(equalTo(isNone(city))))
    }
  )
}
