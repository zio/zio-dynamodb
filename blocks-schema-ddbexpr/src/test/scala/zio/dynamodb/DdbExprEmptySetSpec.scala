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

import zio.blocks.chunk.Chunk
import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnencodableValue
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver, Schema1Compat }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprInterpreter, DdbUpdateExpr, DdbUpdateExprInterpreter }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticDdbExprOps, OpticUpdateOps, SchemaExprBoolBridge }
import zio.test._
import zio.test.Assertion._

import scala.util.Try

object DdbExprEmptySetSpec extends ZIOSpecDefault {

  final case class Inner(codes: Set[Int])
  object Inner {
    implicit val schema: Schema[Inner] = Schema.derived
  }

  private implicit val pairSchema: Schema[(String, Set[String])]        = Schema.derived
  private implicit val tripleSchema: Schema[(String, Int, Set[String])] = Schema.derived

  final case class Doc(
    id: String,
    tags: Set[String],
    blobs: Set[Chunk[Byte]],
    inner: Inner,
    maybe: Option[Set[String]],
    sets: List[Set[String]],
    byKey: Map[String, Set[String]]
  )
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]                 = Schema.derived
    val tags: Lens[Doc, Set[String]]                 = $(_.tags)
    val blobs: Lens[Doc, Set[Chunk[Byte]]]           = $(_.blobs)
    val codes: Lens[Doc, Set[Int]]                   = $(_.inner.codes)
    val maybe: Lens[Doc, Option[Set[String]]]        = $(_.maybe)
    val sets: Lens[Doc, List[Set[String]]]           = $(_.sets)
    def setAt(i: Int): Optional[Doc, Set[String]]    = $(_.sets.at(i))
    def keyAt(k: String): Optional[Doc, Set[String]] = $(_.byKey.atKey(k))
  }

  final case class Tags(value: Set[String])
  object Tags {
    implicit val schema: Schema[Tags] = Schema[Set[String]].transform[Tags](Tags(_), _.value)
  }

  // Fields where a missing attribute doesn't read back as an empty set, and one (`groups`) where it does.
  final case class User(id: String, wrapped: Tags, roles: Set[String] = Set("reader"), groups: Set[String] = Set.empty)
  object User extends CompanionOptics[User] {
    implicit val schema: Schema[User]   = Schema.derived
    val wrapped: Lens[User, Tags]       = $(_.wrapped)
    val roles: Lens[User, Set[String]]  = $(_.roles)
    val groups: Lens[User, Set[String]] = $(_.groups)
  }

  private val user = User("u1", Tags(Set("a")))

  private def refusedForUser(name: String, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver)(
    update: DdbUpdateExpr[User],
    conditions: DdbExpr[User, Boolean]*
  ) =
    test(name) {
      val users = User.schema.deriving(deriver).derive
      assert(DdbUpdateExprInterpreter.toAction(update, users))(
        isSubtype[UpdateExpression.Action.Failure[User]](anything)
      ) && assert(conditions.toList.map(DdbExprInterpreter.toConditionExpression(_, users)))(
        forall(isRight(isSubtype[ConditionExpression.Failure[User]](anything)))
      )
    }

  private val none                      = Set.empty[String]
  private val codec: DynamoDBCodec[Doc] = Doc.schema.deriving(DynamoDBCodecDeriver).derive

  private def path(s: String): ProjectionExpression[Doc, Any]                  =
    ProjectionExpression.$(s).asInstanceOf[ProjectionExpression[Doc, Any]]
  private def absent(s: String): ConditionExpression[Doc]                      = ConditionExpression.AttributeNotExists(path(s))
  private def in(s: String, values: AttributeValue*): ConditionExpression[Doc] =
    ConditionExpression.In(ConditionExpression.Operand.ProjectionExpressionOperand(path(s)), values.toSet)

  private def condition(expr: DdbExpr[Doc, Boolean]) = DdbExprInterpreter.toConditionExpression(expr, codec)
  private def action(update: DdbUpdateExpr[Doc])     = DdbUpdateExprInterpreter.toAction(update, codec)

  private def is(name: String)(expr: DdbExpr[Doc, Boolean], expected: ConditionExpression[Doc]) =
    test(name)(assert(condition(expr))(isRight(equalTo(expected))))

  private def refused(name: String)(expr: DdbExpr[Doc, Boolean]) =
    test(name)(
      assert(condition(expr))(
        isRight(
          isSubtype[ConditionExpression.Failure[Doc]](
            hasField("problem", _.problem, isSubtype[UnencodableValue](anything))
          )
        )
      )
    )

  private def removes(name: String)(update: DdbUpdateExpr[Doc], attribute: String) = {
    val expected: UpdateExpression.Action[Doc] = UpdateExpression.Action.RemoveAction(path(attribute))
    test(s"$name removes it")(assert(action(update))(equalTo(expected)))
  }

  private def updateRefused(name: String, problems: Int = 1)(update: DdbUpdateExpr[Doc]) =
    test(name)(
      assert(action(update))(
        isSubtype[UpdateExpression.Action.Failure[Doc]](
          hasField[UpdateExpression.Action.Failure[Doc], List[Any]](
            "problems",
            _.problems.toList,
            hasSize[Any](equalTo(problems)) && forall(isSubtype[UnencodableValue](anything))
          )
        )
      )
    )

  private def encodeFails[A: Schema](name: String, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver)(value: A) =
    test(name) {
      val encoded = Try(Schema[A].deriving(deriver).derive.encoder(value))
      assert(encoded.toEither)(isLeft(isSubtype[IllegalArgumentException](hasMessage(containsString("empty set")))))
    }

  def spec = suite("Empty sets in High-Level expressions and codecs")(
    suite("conditions on a field")(
      is("=== is a missing attribute")(Doc.tags === none, absent("tags")),
      is("!= is a present attribute")(Doc.tags != none, ConditionExpression.AttributeExists(path("tags"))),
      is("a nested field")(Doc.codes === Set.empty[Int], absent("inner.codes")),
      is("a set of binaries")(Doc.blobs === Set.empty[Chunk[Byte]], absent("blobs")),
      is("Some(Set.empty), stored the same way")(Doc.maybe === Some(none), absent("maybe")),
      is("in with only an empty set")(Doc.tags.in(none), absent("tags")),
      is("in with other sets")(
        Doc.tags.in(none, Set("a")),
        ConditionExpression.Or(in("tags", AttributeValue.StringSet(Set("a"))), absent("tags"))
      ),
      is("in without an empty set is unchanged")(Doc.tags.in(Set("a")), in("tags", AttributeValue.StringSet(Set("a"))))
    ),
    suite("conditions that can't hold")(
      refused("=== on a list element")(Doc.setAt(0) === none),
      refused("=== on a map value")(Doc.keyAt("k") === none),
      refused("in on a list element")(Doc.setAt(0).in(none, Set("a"))),
      refused("=== a list holding an empty set")(Doc.sets === List(Set("a"), none))
    ),
    suite("updates")(
      removes("set on a field")(Doc.tags.set(none), "tags"),
      removes("set on a nested field")(Doc.codes.set(Set.empty[Int]), "inner.codes"),
      removes("set to Some(Set.empty)")(Doc.maybe.set(Some(none)), "maybe"),
      updateRefused("set on a list element")(Doc.setAt(0).set(none)),
      updateRefused("set on a map value")(Doc.keyAt("k").set(none)),
      updateRefused("setIfNotExists")(Doc.tags.setIfNotExists(none)),
      updateRefused("addSet")(Doc.tags.addSet(none)),
      updateRefused("deleteFromSet")(Doc.tags.deleteFromSet(none)),
      updateRefused("appendList reports each empty set", problems = 2)(Doc.sets.appendList(List(none, Set("a"), none))),
      updateRefused("prependList reports each empty set", problems = 2)(Doc.sets.prependList(List(none, none)))
    ),
    suite("a field where a missing attribute doesn't read back as empty")(
      refusedForUser("with a non-empty default")(
        User.roles.set(none),
        User.roles === none,
        User.roles != none,
        User.roles.in(none, Set("a"))
      ),
      refusedForUser("of a wrapper type")(User.wrapped.set(Tags(none)), User.wrapped === Tags(none)),
      refusedForUser(
        "under withRequiredCollectionFields(true)",
        DynamoDBCodecDeriver.withRequiredCollectionFields(true)
      )(User.groups.set(none), User.groups === none),
      encodeFails("put, with a non-empty default")(user.copy(roles = none)),
      encodeFails("put, of a wrapper type")(user.copy(wrapped = Tags(none))),
      encodeFails(
        "put, under withRequiredCollectionFields(true)",
        DynamoDBCodecDeriver.withRequiredCollectionFields(true)
      )(user),
      encodeFails("put, in a nested record")(List(user.copy(roles = none))),
      test("put, with an empty default, is fine") {
        assert(Try(User.schema.deriving(DynamoDBCodecDeriver).derive.encoder(user)).toEither)(isRight(anything))
      },
      test("an empty default is fine") {
        val users                                   = User.schema.deriving(DynamoDBCodecDeriver).derive
        val expected: UpdateExpression.Action[User] = UpdateExpression.Action.RemoveAction(
          ProjectionExpression.$("groups").asInstanceOf[ProjectionExpression[User, Any]]
        )
        assert(DdbUpdateExprInterpreter.toAction(User.groups.set(none), users))(equalTo(expected))
      }
    ),
    suite("codec")(
      encodeFails("in a list")(List(Set("a"), none)),
      encodeFails("in a map")(Map("k" -> none)),
      encodeFails("in a map whose keys aren't strings")(Map(1 -> none)),
      encodeFails("in a tuple")(("a", none)),
      encodeFails("in a 2.x tuple", DynamoDBCodecDeriver.withSchema1TupleCompatibility(Schema1Compat.ReadBothWriteOld))(
        ("a", 1, none)
      ),
      encodeFails("in an optional list element")(List(Option(none))),
      test("a field holding one is still encoded, at any depth of records") {
        val inner = Schema[List[Inner]].deriving(DynamoDBCodecDeriver).derive
        assert(Try(inner.encoder(List(Inner(Set.empty)))).toEither)(isRight(anything))
      }
    )
  )
}
