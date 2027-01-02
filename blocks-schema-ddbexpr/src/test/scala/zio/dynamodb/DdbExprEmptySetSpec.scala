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

import zio.{ durationInt, ZIO }
import zio.blocks.chunk.Chunk
import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.blocks.schema.json.DiscriminatorKind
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

  private implicit val pairSchema: Schema[(String, Set[String])]              = Schema.derived
  private implicit val tripleSchema: Schema[(String, Int, Set[String])]       = Schema.derived
  private implicit val maybePairSchema: Schema[(String, Option[Set[String]])] = Schema.derived

  final case class Doc(
    id: String,
    tags: Set[String],
    blobs: Set[Chunk[Byte]],
    inner: Inner,
    maybe: Option[Set[String]],
    sets: List[Set[String]],
    byKey: Map[String, Set[String]],
    maybes: List[Option[Set[String]]],
    blobSets: List[Set[Chunk[Byte]]],
    twice: Option[Option[Set[String]]]
  )
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]                        = Schema.derived
    val tags: Lens[Doc, Set[String]]                        = $(_.tags)
    val blobs: Lens[Doc, Set[Chunk[Byte]]]                  = $(_.blobs)
    val codes: Lens[Doc, Set[Int]]                          = $(_.inner.codes)
    val maybe: Lens[Doc, Option[Set[String]]]               = $(_.maybe)
    val sets: Lens[Doc, List[Set[String]]]                  = $(_.sets)
    val maybes: Lens[Doc, List[Option[Set[String]]]]        = $(_.maybes)
    def maybeAt(i: Int): Optional[Doc, Option[Set[String]]] = $(_.maybes.at(i))
    val maybeSome: Optional[Doc, Set[String]]               = $(_.maybe.when[Some[Set[String]]].value)
    def maybeSomeAt(i: Int): Optional[Doc, Set[String]]     = $(_.maybes.at(i).when[Some[Set[String]]].value)
    def blobsAt(i: Int): Optional[Doc, Set[Chunk[Byte]]]    = $(_.blobSets.at(i))
    val twiceSome: Optional[Doc, Set[String]]               =
      $(_.twice.when[Some[Option[Set[String]]]].value.when[Some[Set[String]]].value)
    def setAt(i: Int): Optional[Doc, Set[String]]           = $(_.sets.at(i))
    def keyAt(k: String): Optional[Doc, Set[String]]        = $(_.byKey.atKey(k))
  }

  final case class Tags(value: Set[String])
  object Tags {
    implicit val schema: Schema[Tags] = Schema[Set[String]].transform[Tags](Tags(_), _.value)
  }

  // Fields where a missing attribute doesn't read back as an empty set, and ones with an empty default, where it does.
  final case class User(
    id: String,
    wrapped: Tags,
    plain: Set[String],
    roles: Set[String] = Set("reader"),
    groups: Set[String] = Set.empty,
    labels: Tags = Tags(Set.empty),
    maybe: Option[Set[String]] = Some(Set.empty)
  )
  object User extends CompanionOptics[User] {
    implicit val schema: Schema[User]          = Schema.derived
    val wrapped: Lens[User, Tags]              = $(_.wrapped)
    val plain: Lens[User, Set[String]]         = $(_.plain)
    val labels: Lens[User, Tags]               = $(_.labels)
    val maybe: Lens[User, Option[Set[String]]] = $(_.maybe)
    val roles: Lens[User, Set[String]]         = $(_.roles)
    val groups: Lens[User, Set[String]]        = $(_.groups)
  }

  private val user = User("u1", Tags(Set("a")), Set("a"))

  // An empty set, a wrapped one and Some(Set.empty), each the field's default: left out by `put`, and read back.
  private def emptyDefaults(name: String, deriver: DynamoDBCodecDeriver) =
    test(s"an empty default is fine $name") {
      val users   = User.schema.deriving(deriver).derive
      val stored  = users.toItem(user).map.filterNot { case (_, av) => DynamoDBCodec.isEmptySet(av) }
      val updates = List(User.groups.set(none), User.labels.set(Tags(none)), User.maybe.set(Some(none)))
      assert(users.fromItem(Item(stored)))(isRight(equalTo(user))) &&
      assert(stored.keySet)(equalTo(Set("id", "wrapped", "plain", "roles"))) &&
      assert(updates.map(DdbUpdateExprInterpreter.toAction(_, users)))(
        forall(isSubtype[UpdateExpression.Action.RemoveAction[User]](anything))
      )
    }

  final case class Codes(codes: Set[Int], names: Set[String])
  object Codes {
    implicit val schema: Schema[Codes] = Schema.derived
  }

  // A field whose default holds the same record, with the same field empty.
  sealed trait Node
  final case class Leaf(value: Set[String])                     extends Node
  final case class Branch(node: Node = Branch(Leaf(Set.empty))) extends Node
  object Leaf {
    implicit val schema: Schema[Leaf] = Schema[Set[String]].transform[Leaf](Leaf(_), _.value)
  }
  object Node {
    implicit val schema: Schema[Node] = Schema.derived
  }

  private val intAsString: DynamoDBCodec[Int]     = new DynamoDBCodec[Int] {
    def encoder: Encoder[Int] = i => AttributeValue.String(i.toString)
    def decoder: Decoder[Int] = _ => Right(0)
  }
  private val stringAsNull: DynamoDBCodec[String] = new DynamoDBCodec[String] {
    def encoder: Encoder[String] = _ => AttributeValue.Null
    def decoder: Decoder[String] = _ => Right("")
  }

  private def wrongElement(name: String, value: Codes) =
    test(name) {
      val codec   = Codes.schema
        .deriving(DynamoDBCodecDeriver)
        .instance(Schema[Int].reflect.typeId, intAsString)
        .instance(Schema[String].reflect.typeId, stringAsNull)
        .derive
      val encoded = Try(codec.encoder(value)).toEither
      assert(encoded)(isLeft(isSubtype[IllegalArgumentException](hasMessage(containsString("element codec wrote")))))
    }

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

  final case class Roles(id: String, roles: Set[String] = Set("reader"))
  object Roles {
    implicit val schema: Schema[Roles] = Schema.derived
  }

  private val none                      = Set.empty[String]
  private val codec: DynamoDBCodec[Doc] = Doc.schema.deriving(DynamoDBCodecDeriver).derive

  private def path(s: String): ProjectionExpression[Doc, Any]                  =
    ProjectionExpression.$(s).asInstanceOf[ProjectionExpression[Doc, Any]]
  private def absent(s: String): ConditionExpression[Doc]                      = ConditionExpression.AttributeNotExists(path(s))
  private def in(s: String, values: AttributeValue*): ConditionExpression[Doc] =
    ConditionExpression.In(ConditionExpression.Operand.ProjectionExpressionOperand(path(s)), values.toSet)

  private def equalsTo(s: String, av: AttributeValue): ConditionExpression[Doc]  =
    ConditionExpression.Equals(
      ConditionExpression.Operand.ProjectionExpressionOperand(path(s)),
      ConditionExpression.Operand.ValueOperand(av)
    )
  private def setTo(s: String, av: AttributeValue): UpdateExpression.Action[Doc] =
    UpdateExpression.Action.SetAction(path(s), UpdateExpression.SetOperand.ValueOperand(av))

  private def listOf(avs: AttributeValue*): AttributeValue.List         = AttributeValue.List(Chunk.fromIterable(avs))
  private def mapOf(entries: (String, AttributeValue)*): AttributeValue = AttributeValue.Map(entries.map {
    case (k, av) => AttributeValue.String(k) -> av
  }.toMap)
  private val one: AttributeValue                                       = AttributeValue.Number(BigDecimal(1))
  private val aAndNull: AttributeValue.List                             =
    listOf(AttributeValue.StringSet(Set("a")), AttributeValue.Null)

  private def stores(name: String)(update: DdbUpdateExpr[Doc], expected: UpdateExpression.Action[Doc]) =
    test(s"$name stores NULL")(assert(action(update))(equalTo(expected)))

  private def readsBack[A: Schema](name: String, deriver: DynamoDBCodecDeriver = DynamoDBCodecDeriver)(
    value: A,
    stored: AttributeValue
  ) =
    test(s"$name is stored as NULL and read back") {
      val codec = Schema[A].deriving(deriver).derive
      assertTrue(codec.encoder(value) == stored, codec.decoder(stored) == Right(value))
    }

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

  private def cantCopy(name: String)(update: DdbUpdateExpr[Doc]) =
    test(s"copying $name fails")(
      assert(action(update))(
        isSubtype[UpdateExpression.Action.Failure[Doc]](
          hasField[UpdateExpression.Action.Failure[Doc], String](
            "problems",
            _.problems.toList.map(_.toString).mkString,
            containsString("can't be copied")
          )
        )
      )
    )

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
      refused("< on a list element")(Doc.setAt(0) < none),
      refused("=== on an optional list element")(Doc.maybeAt(0) === Some(none)),
      refused("in on an optional list element")(Doc.maybeAt(0).in(Some(none), Some(Set("a")))),
      refused("=== a list holding Some(Set.empty)")(Doc.maybes === List(Some(Set("a")), Some(none)))
    ),
    suite("conditions inside a list or map, where an empty set is stored as NULL")(
      is("=== on a list element")(Doc.setAt(0) === none, equalsTo("sets[0]", AttributeValue.Null)),
      is("=== on a map value")(Doc.keyAt("k") === none, equalsTo("byKey.k", AttributeValue.Null)),
      is("in on a list element")(
        Doc.setAt(0).in(none, Set("a")),
        in("sets[0]", AttributeValue.Null, AttributeValue.StringSet(Set("a")))
      ),
      is("< with a set field is sent as it is, not as ===")(
        Doc.tags < Doc.setAt(0),
        ConditionExpression.LessThan(
          ConditionExpression.Operand.ProjectionExpressionOperand(path("tags")),
          ConditionExpression.Operand.ProjectionExpressionOperand(path("sets[0]"))
        )
      ),
      is("=== a list holding an empty set")(Doc.sets === List(Set("a"), none), equalsTo("sets", aAndNull))
    ),
    suite("updates")(
      removes("set on a field")(Doc.tags.set(none), "tags"),
      removes("set on a nested field")(Doc.codes.set(Set.empty[Int]), "inner.codes"),
      removes("set to Some(Set.empty)")(Doc.maybe.set(Some(none)), "maybe"),
      stores("set on a list element")(Doc.setAt(0).set(none), setTo("sets[0]", AttributeValue.Null)),
      stores("set on a map value")(Doc.keyAt("k").set(none), setTo("byKey.k", AttributeValue.Null)),
      stores("appendList")(
        Doc.sets.appendList(List(Set("a"), none)),
        UpdateExpression.Action.SetAction(path("sets"), UpdateExpression.SetOperand.ListAppend(path("sets"), aAndNull))
      ),
      updateRefused("set on an optional list element")(Doc.maybeAt(0).set(Some(none))),
      cantCopy("a list element to a field, which couldn't be read with a NULL")(Doc.tags.set(Doc.setAt(0))),
      cantCopy("a list element to an optional field, which would read it as None")(Doc.maybeSome.set(Doc.setAt(0))),
      cantCopy("an optional list element's value to a field")(Doc.tags.set(Doc.maybeSomeAt(0))),
      cantCopy("an optional list element's value to a list element")(Doc.setAt(0).set(Doc.maybeSomeAt(0))),
      cantCopy("the value inside two Options, where Some(None) is stored as NULL")(Doc.tags.set(Doc.twiceSome)),
      test("copying 2.x's List form of a set from a list fails too, as another service may have stored NULL there") {
        val old = Doc.schema
          .deriving(DynamoDBCodecDeriver.withSchema1ByteSequenceCompatibility(Schema1Compat.ReadBothWriteOld))
          .derive
        assert(DdbUpdateExprInterpreter.toAction(Doc.blobs.set(Doc.blobsAt(0)), old))(
          isSubtype[UpdateExpression.Action.Failure[Doc]](anything)
        )
      },
      test("copying is allowed between list elements, from a field to one, and where NULL is None on both sides") {
        assert(
          List(
            action(Doc.setAt(1).set(Doc.setAt(0))),
            action(Doc.setAt(0).set(Doc.tags)),
            action(Doc.tags.set(Doc.maybeSome)),
            action(Doc.maybeSomeAt(1).set(Doc.maybeSomeAt(0)))
          )
        )(
          forall(isSubtype[UpdateExpression.Action.SetAction[Doc, _]](anything))
        )
      },
      updateRefused("addSet on a list element")(Doc.setAt(0).addSet(none)),
      updateRefused("deleteFromSet on a map value")(Doc.keyAt("k").deleteFromSet(none)),
      updateRefused("setIfNotExists")(Doc.tags.setIfNotExists(none)),
      updateRefused("addSet")(Doc.tags.addSet(none)),
      updateRefused("deleteFromSet")(Doc.tags.deleteFromSet(none)),
      updateRefused("appendList reports each Some(Set.empty)", problems = 2)(
        Doc.maybes.appendList(List(Some(none), Some(Set("a")), Some(none)))
      ),
      updateRefused("prependList reports each Some(Set.empty)", problems = 2)(
        Doc.maybes.prependList(List(Some(none), Some(none)))
      )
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
      )(User.plain.set(none), User.plain === none),
      encodeFails("put, with a non-empty default")(user.copy(roles = none)),
      encodeFails("put, of a wrapper type")(user.copy(wrapped = Tags(none))),
      encodeFails(
        "put, under withRequiredCollectionFields(true)",
        DynamoDBCodecDeriver.withRequiredCollectionFields(true)
      )(user.copy(plain = none)),
      encodeFails("put, in a nested record")(List(user.copy(roles = none))),
      emptyDefaults("by default", DynamoDBCodecDeriver),
      emptyDefaults(
        "under withRequiredCollectionFields(true)",
        DynamoDBCodecDeriver.withRequiredCollectionFields(true)
      ),
      test("a default that contains its own record still fails, rather than never finishing") {
        val nodes = Node.schema.deriving(DynamoDBCodecDeriver.withDiscriminatorKind(DiscriminatorKind.None)).derive
        ZIO
          .attemptBlockingInterrupt(nodes.encoder(Branch(Leaf(none))))
          .either
          .timeout(10.seconds)
          .map(encoded =>
            assert(encoded)(isSome(isLeft(isSubtype[IllegalArgumentException](hasMessage(containsString("'node'"))))))
          )
      } @@ TestAspect.withLiveClock
    ),
    suite("a set whose element codec writes another type fails, instead of dropping elements")(
      wrongElement("numbers", Codes(Set(1, 2), Set("a"))),
      wrongElement("strings", Codes(Set.empty, Set("a")))
    ),
    suite("codec")(
      readsBack("in a list")(List(Set("a"), none), aAndNull),
      readsBack("in a list of numbers")(List(Set.empty[Int]), listOf(AttributeValue.Null)),
      readsBack("in a list of binaries")(List(Set.empty[Chunk[Byte]]), listOf(AttributeValue.Null)),
      readsBack("in a list of a wrapper type")(List(Tags(none)), listOf(AttributeValue.Null)),
      readsBack("in a set of sets")(Set(none), listOf(AttributeValue.Null)),
      readsBack("in a list in a list")(List(List(none), Nil), listOf(listOf(AttributeValue.Null), listOf())),
      readsBack("in a map")(Map("k" -> none), mapOf("k" -> AttributeValue.Null)),
      readsBack("in a map whose keys aren't strings")(Map(1 -> none), listOf(listOf(one, AttributeValue.Null))),
      readsBack("as a map key")(Map(none -> 1), listOf(listOf(AttributeValue.Null, one))),
      readsBack("in a tuple")(("a", none), listOf(AttributeValue.String("a"), AttributeValue.Null)),
      readsBack("in a 2.x tuple", DynamoDBCodecDeriver.withSchema1TupleCompatibility(Schema1Compat.ReadBothWriteOld))(
        ("a", 1, none),
        listOf(listOf(AttributeValue.String("a"), one), AttributeValue.Null)
      ),
      readsBack("in an Either")(Left(none): Either[Set[String], Int], mapOf("Left" -> AttributeValue.Null)),
      test("one written as NULL is read by a codec that writes 2.x's List form of a set") {
        val old = DynamoDBCodecDeriver
          .withSchema1ByteSequenceCompatibility(Schema1Compat.ReadBothWriteOld)
          .withSchema1ByteCompatibility(Schema1Compat.ReadBothWriteOld)
        assertTrue(
          Schema[List[Set[Chunk[Byte]]]].deriving(old).derive.decoder(listOf(AttributeValue.Null)) ==
            Right(List(Set.empty[Chunk[Byte]])),
          Schema[List[Set[Byte]]].deriving(old).derive.decoder(listOf(AttributeValue.Null)) ==
            Right(List(Set.empty[Byte]))
        )
      },
      test("a list still tells None from an empty set, by refusing Some(Set.empty)") {
        val maybes = Schema[List[Option[Set[String]]]].deriving(DynamoDBCodecDeriver).derive
        assertTrue(maybes.decoder(maybes.encoder(List(None, Some(Set("a"))))) == Right(List(None, Some(Set("a")))))
      },
      encodeFails("in an optional list element")(List(Option(none))),
      encodeFails("in an optional map value")(Map("k" -> Option(none))),
      encodeFails("in an optional tuple element")(("a", Option(none))),
      encodeFails("in an optional side of an Either")(Left(Some(none)): Either[Option[Set[String]], Int]),
      test("a field with a non-empty default reads as empty when missing under withRequireDefaultValueFields(true)") {
        val codec = Schema[Roles].deriving(DynamoDBCodecDeriver.withRequireDefaultValueFields(true)).derive
        val saved = Roles("u1", none)
        assertTrue(codec.decoder(codec.encoder(saved)) == Right(saved))
      },
      test("a field holding one is left out, at any depth of records") {
        val inner                    = Schema[List[Inner]].deriving(DynamoDBCodecDeriver).derive
        val expected: AttributeValue = AttributeValue.List(Chunk(AttributeValue.Map.empty))
        assertTrue(inner.encoder(List(Inner(Set.empty))) == expected)
      }
    )
  )
}
