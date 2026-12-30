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
import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver, Schema1Compat }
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
    labels: Map[String, Option[String]],
    rating: Option[Option[Int]],
    hint: Maybe[Option[String]]
  )
  object Order extends CompanionOptics[Order] {
    implicit val schema: Schema[Order]                      = Schema.derived
    val note: Lens[Order, Option[String]]                   = $(_.note)
    val city: Lens[Order, Option[String]]                   = $(_.address.city)
    def noteAt(i: Int): Optional[Order, Option[String]]     = $(_.notes.at(i))
    def labelAt(k: String): Optional[Order, Option[String]] = $(_.labels.atKey(k))
    val rating: Lens[Order, Option[Option[Int]]]            = $(_.rating)
    val hint: Lens[Order, Maybe[Option[String]]]            = $(_.hint)
  }

  private def interpret(
    expr: DdbExpr[Order, Boolean],
    deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver
  ): Either[DynamoDBError.QueryBuilderError.Problem, ConditionExpression[Order]] =
    DdbExprInterpreter.toConditionExpression(expr, Order.schema.deriving(deriver).derive)

  private def equalsNull[A](p: ProjectionExpression[A, Any]): ConditionExpression[A] =
    ConditionExpression.Equals(
      ConditionExpression.Operand.ProjectionExpressionOperand[A](p),
      ConditionExpression.Operand.ValueOperand[A](AttributeValue.Null)
    )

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

  // A field whose default isn't None: leaving None out would read back as the default.
  final case class User(id: String, tier: Option[String] = Some("free"))
  object User extends CompanionOptics[User] {
    implicit val schema: Schema[User]    = Schema.derived
    val tier: Lens[User, Option[String]] = $(_.tier)
  }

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

  def spec = suite("None in High-Level expressions")(conditions, updates, customCodec)

  // A hand-written codec for the `note` field that stores `None` as "none", or that rejects `None`.
  private def noteCodec(rejectNone: Boolean): DynamoDBCodec[Option[String]] =
    new DynamoDBCodec[Option[String]] {
      def encoder: Encoder[Option[String]] = {
        case Some(s) => AttributeValue.String(s)
        case None    => if (rejectNone) throw new IllegalArgumentException("no None") else AttributeValue.String("none")
      }
      def decoder: Decoder[Option[String]] = {
        case AttributeValue.String("none") => Right(None)
        case AttributeValue.String(s)      => Right(Some(s))
        case _                             => Right(None)
      }
    }

  private def withNoteCodec(rejectNone: Boolean): DynamoDBCodec[Order] =
    Order.schema.deriving(DynamoDBCodecDeriver).instance(Order.note, noteCodec(rejectNone)).derive

  private lazy val customCodec = suite("a field with its own codec")(
    test("=== None, != None and in(None, ...) match a missing attribute or what the codec writes for None") {
      val codec   = withNoteCodec(rejectNone = false)
      val none    = AttributeValue.String("none")
      val missing = ConditionExpression.Or(
        ConditionExpression.AttributeNotExists(note),
        ConditionExpression.Equals(path(note), value(none))
      )
      assert(DdbExprInterpreter.toConditionExpression(Order.note === None, codec))(isRight(equalTo(missing))) &&
      assert(DdbExprInterpreter.toConditionExpression(Order.note != None, codec))(
        isRight(equalTo(ConditionExpression.Not(missing)))
      ) &&
      assert(DdbExprInterpreter.toConditionExpression(Order.note.in(None, Some("a")), codec))(
        isRight(
          equalTo(
            ConditionExpression.Or(
              ConditionExpression.In(path(note), Set[AttributeValue](AttributeValue.String("a"))),
              missing
            )
          )
        )
      )
    },
    test("set(None) removes the attribute without calling the codec, as put does") {
      val codec = withNoteCodec(rejectNone = true)
      assert(DdbUpdateExprInterpreter.toAction(Order.note.set(None), codec))(
        equalTo(UpdateExpression.Action.RemoveAction(note))
      )
    }
  )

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
    test("writes NULL for a field whose default isn't None, so it reads back as None") {
      val codec = User.schema.deriving(DynamoDBCodecDeriver).derive
      assert(DdbUpdateExprInterpreter.toAction(User.tier.set(None), codec))(
        equalTo(
          UpdateExpression.Action.SetAction(
            ProjectionExpression.$("tier").asInstanceOf[ProjectionExpression[User, Any]],
            UpdateExpression.SetOperand.ValueOperand(AttributeValue.Null)
          )
        )
      )
    },
    test("put stores None as NULL for a field whose default isn't None, so it reads back as None") {
      val codec   = User.schema.deriving(DynamoDBCodecDeriver).derive
      val written = codec.encoder(User("u1", None))
      assert(written)(
        isSubtype[AttributeValue.Map](
          hasField[AttributeValue.Map, Option[AttributeValue]](
            "value",
            _.value.get(AttributeValue.String("tier")),
            isSome(equalTo(AttributeValue.Null))
          )
        )
      ) && assert(codec.decoder(written))(isRight(equalTo(User("u1", None))))
    },
    test("writes NULL for Some(None), as put does") {
      val rating = ProjectionExpression.$("rating").asInstanceOf[ProjectionExpression[Order, Any]]
      assert(action(Order.rating.set(Some(None))))(equalTo(setNull(rating))) &&
      assert(action(Order.rating.set(None)))(equalTo(UpdateExpression.Action.RemoveAction(rating)))
    },
    test("writes NULL for a present Maybe holding None, as put does") {
      val hint = ProjectionExpression.$("hint").asInstanceOf[ProjectionExpression[Order, Any]]
      assert(action(Order.hint.set(Maybe.present(None))))(equalTo(setNull(hint))) &&
      assert(action(Order.hint.set(Maybe.absent[Option[String]])))(equalTo(UpdateExpression.Action.RemoveAction(hint)))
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
    },
    test("under 2.x compatibility, since put still leaves None out") {
      val deriver = DynamoDBCodecDeriver.withSchema1NoneCompatibility(Schema1Compat.ReadBothWriteOld)
      assert(interpret(Order.note === None, deriver))(isRight(equalTo(isNone(note))))
    },
    test("only NULL for a nested empty value, which put stores as NULL: Some(None), or a present Maybe holding None") {
      val rating = ProjectionExpression.$("rating").asInstanceOf[ProjectionExpression[Order, Any]]
      val hint   = ProjectionExpression.$("hint").asInstanceOf[ProjectionExpression[Order, Any]]
      val nulls  = Set[AttributeValue](AttributeValue.Null)
      assert(interpret(Order.rating === Some(None)))(isRight(equalTo(equalsNull(rating)))) &&
      assert(interpret(Order.rating.in(Some(None))))(
        isRight(equalTo(ConditionExpression.In(path(rating), nulls)))
      ) &&
      assert(interpret(Order.hint === Maybe.present(None)))(isRight(equalTo(equalsNull(hint))))
    },
    test("still missing or NULL for the outer empty value of a nested optional") {
      val rating = ProjectionExpression.$("rating").asInstanceOf[ProjectionExpression[Order, Any]]
      val hint   = ProjectionExpression.$("hint").asInstanceOf[ProjectionExpression[Order, Any]]
      assert(interpret(Order.rating === None))(isRight(equalTo(isNone(rating)))) &&
      assert(interpret(Order.rating.in(None, Some(None))))(isRight(equalTo(isNone(rating)))) &&
      assert(interpret(Order.hint === Maybe.absent[Option[String]]))(isRight(equalTo(isNone(hint))))
    },
    test("only NULL where a missing attribute isn't None: a list element, a map value, a field defaulting to Some") {
      val userCodec = User.schema.deriving(DynamoDBCodecDeriver).derive
      val tier      = ProjectionExpression.$("tier").asInstanceOf[ProjectionExpression[User, Any]]
      assert(interpret(Order.noteAt(0) === None))(isRight(equalTo(equalsNull(noteAt0)))) &&
      assert(interpret(Order.labelAt("k") === None))(isRight(equalTo(equalsNull(labelK)))) &&
      assert(DdbExprInterpreter.toConditionExpression(User.tier === None, userCodec))(
        isRight(equalTo(equalsNull(tier)))
      )
    }
  )
}
