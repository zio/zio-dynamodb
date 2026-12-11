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

import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.test._
import zio.test.Assertion._

// Opaque types with no `given Schema`: the record's derived schema sees through them, and the
// comparison operators encode the literal with the optic's own focus schema.
// Defined at file scope to avoid macro circular init with CompanionOptics.
opaque type ShipmentRef = String
object ShipmentRef:
  def apply(s: String): ShipmentRef = s

opaque type Quantity = Int
object Quantity:
  def apply(n: Int): Quantity = n

case class Shipment(ref: ShipmentRef, units: Quantity) derives Schema
object Shipment extends CompanionOptics[Shipment]:
  val ref: Lens[Shipment, ShipmentRef] = $(_.ref)
  val units: Lens[Shipment, Quantity]  = $(_.units)

object DdbExprOpaqueTypeNoGivenSpec extends ZIOSpecDefault {

  private def interpret(
    expr: DdbExpr[Shipment, Boolean]
  ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Shipment]] =
    DdbExprInterpreter.toConditionExpression(expr, summon[Schema[Shipment]].deriving(DynamoDBCodecDeriver).derive)

  private val one: AttributeValue = AttributeValue.Number(BigDecimal(1))

  private def literal(av: AttributeValue): Assertion[ConditionExpression.Operand[_, Any]] =
    isSubtype[ConditionExpression.Operand.ValueOperand[_]](hasField("value", _.value, equalTo(av)))

  def spec = suite("DdbExpr - Scala 3 opaque type fields with no given Schema")(
    test("=== on an opaque String encodes the literal as a String") {
      assert(interpret(Shipment.ref === ShipmentRef("A-1")))(
        isRight(
          isSubtype[ConditionExpression.Equals[_]](
            hasField("right", _.right, literal(AttributeValue.String("A-1")))
          )
        )
      )
    },
    test("=== on an opaque Int encodes the literal as a Number") {
      assert(interpret(Shipment.units === Quantity(1)))(
        isRight(isSubtype[ConditionExpression.Equals[_]](hasField("right", _.right, literal(one))))
      )
    },
    test("!=") {
      assert(interpret(Shipment.units != Quantity(1)))(
        isRight(isSubtype[ConditionExpression.NotEqual[_]](hasField("right", _.right, literal(one))))
      )
    },
    test(">") {
      assert(interpret(Shipment.units > Quantity(1)))(
        isRight(isSubtype[ConditionExpression.GreaterThan[_]](hasField("right", _.right, literal(one))))
      )
    },
    test(">=") {
      assert(interpret(Shipment.units >= Quantity(1)))(
        isRight(isSubtype[ConditionExpression.GreaterThanOrEqual[_]](hasField("right", _.right, literal(one))))
      )
    },
    test("<") {
      assert(interpret(Shipment.units < Quantity(1)))(
        isRight(isSubtype[ConditionExpression.LessThan[_]](hasField("right", _.right, literal(one))))
      )
    },
    test("<=") {
      assert(interpret(Shipment.units <= Quantity(1)))(
        isRight(isSubtype[ConditionExpression.LessThanOrEqual[_]](hasField("right", _.right, literal(one))))
      )
    },
    test("comparisons compose with && and !") {
      val expr: DdbExpr[Shipment, Boolean] = (Shipment.ref === ShipmentRef("A-1")) && !(Shipment.units < Quantity(1))
      assert(interpret(expr))(isRight(isSubtype[ConditionExpression.And[_]](anything)))
    }
  )
}
