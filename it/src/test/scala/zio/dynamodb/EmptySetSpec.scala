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

import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import zio._
import zio.blocks.schema.{ CompanionOptics, Lens, Optional, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnencodableValue
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi, DdbUpdateExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticDdbExprOps, OpticUpdateOps, SchemaExprBoolBridge }
import zio.test._
import zio.test.Assertion._

// DynamoDB can't store an empty set, so a field holding one is left out of the item.
object EmptySetSpec extends DynamoDBLocalSpec {

  final case class Doc(id: String, tags: Set[String], sets: List[Set[String]], byKey: Map[String, Set[Int]])
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]         = Schema.derived
    val id: Lens[Doc, String]                = $(_.id)
    val tags: Lens[Doc, Set[String]]         = $(_.tags)
    val firstSet: Optional[Doc, Set[String]] = $(_.sets.at(0))
  }

  final case class Nested(
    id: String,
    sets: List[Set[String]],
    byKey: Map[String, Set[Int]],
    pair: (String, Set[String]),
    side: Either[Set[String], Int],
    maybes: List[Option[Set[String]]] = Nil
  )
  object Nested extends CompanionOptics[Nested] {
    private implicit val pairSchema: Schema[(String, Set[String])] = Schema.derived
    implicit val schema: Schema[Nested]                            = Schema.derived
    val id: Lens[Nested, String]                                   = $(_.id)
    val sets: Lens[Nested, List[Set[String]]]                      = $(_.sets)
    val byKey: Lens[Nested, Map[String, Set[Int]]]                 = $(_.byKey)
    val pair: Lens[Nested, (String, Set[String])]                  = $(_.pair)
    val side: Lens[Nested, Either[Set[String], Int]]               = $(_.side)
    def maybeSomeAt(i: Int): Optional[Nested, Set[String]]         = $(_.maybes.at(i).when[Some[Set[String]]].value)
    def setAt(i: Int): Optional[Nested, Set[String]]               = $(_.sets.at(i))
    def keyAt(k: String): Optional[Nested, Set[Int]]               = $(_.byKey.atKey(k))
  }

  final case class Maybe(id: String, maybe: Option[Set[String]], sets: List[Set[String]])
  object Maybe extends CompanionOptics[Maybe] {
    implicit val schema: Schema[Maybe]         = Schema.derived
    val some: Optional[Maybe, Set[String]]     = $(_.maybe.when[Some[Set[String]]].value)
    val firstSet: Optional[Maybe, Set[String]] = $(_.sets.at(0))
  }

  final case class User(id: String, roles: Set[String] = Set("reader"))
  object User {
    implicit val schema: Schema[User] = Schema.derived
  }

  final case class Inner(tags: Set[String])
  object Inner {
    implicit val schema: Schema[Inner] = Schema.derived
  }
  final case class Outer(id: String, inner: Inner, inners: List[Inner])
  object Outer extends CompanionOptics[Outer] {
    implicit val schema: Schema[Outer] = Schema.derived
    val id: Lens[Outer, String]        = $(_.id)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private val none   = Set.empty[String]
  private val key    = Doc.id.partitionKey === "d1"
  private val empty  = Doc("d1", none, Nil, Map.empty)
  private val tagged = empty.copy(tags = Set("a"))

  // Which of an untagged and a tagged item a filter matches.
  private def matches(name: String, condition: DdbExpr[Doc, Boolean])(expected: Set[String]*) =
    test(name) {
      withSingleIdKeyTable { (tableName, interp) =>
        val docs = DdbExprApi.Table[Doc](tableName)
        for {
          _    <- interp.run(DdbExprApi.put(docs, empty))
          _    <- interp.run(DdbExprApi.put(docs, tagged.copy(id = "d2")))
          page <- interp.run(DdbExprApi.scan(docs, 10).filter(condition))
        } yield assertTrue(page.items.collect { case Right(doc) => doc.tags }.toSet == expected.toSet)
      }
    }

  private val failsUnencodable: Assertion[Exit[Any, Any]] =
    fails(
      isSubtype[QueryBuilderError](
        hasField[QueryBuilderError, List[Any]](
          "problems",
          _.problems.toList,
          hasSize[Any](equalTo(1)) && forall(isSubtype[UnencodableValue](anything))
        )
      )
    )

  private def putFails[A: Schema](name: String, value: A) =
    test(name) {
      withSingleIdKeyTable { (tableName, interp) =>
        val query = DdbExprApi.put(DdbExprApi.Table[A](tableName), value)
        for {
          exit   <- interp.run(query).exit
          stored <- interp.run(DynamoDBQuery.scan(tableName, 10)).map(_.items)
        } yield assert(exit)(failsUnencodable) && assertTrue(stored.isEmpty)
      }
    }

  private def lowLevelFails(name: String)(query: String => DynamoDBQuery[Any, _]) =
    test(s"$name, changing nothing") {
      withSingleIdKeyTable { (tableName, interp) =>
        val existing = Item("id" -> "d1", "tags" -> Set("a"), "l" -> List(Set("a")))
        for {
          _      <- interp.run(DynamoDBQuery.putItem(tableName, existing))
          exit   <- interp.run(query(tableName)).exit
          stored <- interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "d1")))
        } yield assert(exit)(failsUnencodable) && assertTrue(stored.contains(existing))
      }
    }

  def spec =
    suite("Empty sets, against DynamoDB Local")(
      matches("=== Set.empty", Doc.tags === none)(none),
      matches("!= Set.empty", Doc.tags != none)(Set("a")),
      matches("in with an empty set", Doc.tags.in(none, Set("a")))(none, Set("a")),
      test("set(Set.empty) clears a set, and it reads back as empty") {
        withSingleIdKeyTable { (tableName, interp) =>
          val docs = DdbExprApi.Table[Doc](tableName)
          for {
            _      <- interp.run(DdbExprApi.put(docs, tagged))
            _      <- interp.run(DdbExprApi.update(docs)(key)(Doc.tags.set(none)))
            stored <- interp.run(DdbExprApi.get(docs)(key))
          } yield assertTrue(stored.contains(Right(empty)))
        }
      },
      test("one inside a list, map, tuple or Either is stored as NULL, read back, and matched") {
        withSingleIdKeyTable { (tableName, interp) =>
          val table      = DdbExprApi.Table[Nested](tableName)
          val noInts     = Set.empty[Int]
          val nested     = Nested("d1", List(Set("a"), none, Set("b")), Map("k" -> noInts), ("p", none), Left(none))
          val conditions = List[DdbExpr[Nested, Boolean]](
            Nested.sets === nested.sets,
            Nested.byKey === nested.byKey,
            Nested.pair === nested.pair,
            Nested.side === nested.side,
            Nested.setAt(1) === none,
            Nested.setAt(1).in(none, Set("z")),
            Nested.setAt(0) != none,
            Nested.keyAt("k") === noInts
          )
          for {
            _       <- interp.run(DdbExprApi.put(table, nested))
            stored  <- interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "d1")))
            back    <- interp.run(DdbExprApi.get(table)(Nested.id.partitionKey === "d1"))
            matched <- ZIO.foreach(conditions)(c => interp.run(DdbExprApi.scan(table, 10).filter(c)).map(_.items.size))
          } yield assertTrue(
            back.contains(Right(nested)),
            stored
              .flatMap(_.map.get("sets"))
              .contains(
                AttributeValue.List(
                  List(AttributeValue.StringSet(Set("a")), AttributeValue.Null, AttributeValue.StringSet(Set("b")))
                )
              ),
            matched == List.fill(conditions.size)(1)
          )
        }
      },
      test("a set field and a set in a list are equal when both are empty, and only then") {
        withSingleIdKeyTable { (tableName, interp) =>
          val docs                                       = DdbExprApi.Table[Doc](tableName)
          val items                                      = List(
            Doc("both", none, List(none), Map.empty),
            Doc("field", none, List(Set("a")), Map.empty),
            Doc("element", Set("a"), List(none), Map.empty),
            Doc("same", Set("a"), List(Set("a")), Map.empty)
          )
          def matching(condition: DdbExpr[Doc, Boolean]) =
            interp
              .run(DdbExprApi.scan(docs, 10).filter(condition))
              .map(_.items.collect { case Right(doc) => doc.id }.toSet)
          for {
            _         <- ZIO.foreachDiscard(items)(doc => interp.run(DdbExprApi.put(docs, doc)))
            equal     <- matching(Doc.tags === Doc.firstSet)
            flipped   <- matching(Doc.firstSet === Doc.tags)
            different <- matching(Doc.tags != Doc.firstSet)
          } yield assertTrue(
            equal == Set("both", "same"),
            flipped == equal,
            different == Set("field", "element")
          )
        }
      },
      test("None in a list isn't equal to an empty set in one, though both are stored as NULL") {
        withSingleIdKeyTable { (tableName, interp) =>
          val table                                                            = DdbExprApi.Table[Nested](tableName)
          def nested(id: String, set: Set[String], maybe: Option[Set[String]]) =
            Nested(id, List(set), Map.empty, ("p", none), Right(1), List(maybe))
          val items                                                            = List(
            nested("nulls", none, None),
            nested("same", Set("a"), Some(Set("a"))),
            nested("other", Set("a"), None)
          )
          def matching(condition: DdbExpr[Nested, Boolean])                    =
            interp
              .run(DdbExprApi.scan(table, 10).filter(condition))
              .map(_.items.collect { case Right(item) => item.id }.toSet)
          for {
            _         <- ZIO.foreachDiscard(items)(item => interp.run(DdbExprApi.put(table, item)))
            equal     <- matching(Nested.maybeSomeAt(0) === Nested.setAt(0))
            flipped   <- matching(Nested.setAt(0) === Nested.maybeSomeAt(0))
            different <- matching(Nested.maybeSomeAt(0) != Nested.setAt(0))
          } yield assertTrue(equal == Set("same"), flipped == equal, different == Set("nulls", "other"))
        }
      },
      test("an optional field holding NULL for None isn't equal to an empty set in a list") {
        withSingleIdKeyTable { (tableName, interp) =>
          val table                                     = DdbExprApi.Table[Maybe](tableName)
          val item                                      = Item("id" -> "d1", "maybe" -> Option.empty[String], "sets" -> List(Option.empty[String]))
          def count(condition: DdbExpr[Maybe, Boolean]) =
            interp.run(DdbExprApi.scan(table, 10).filter(condition)).map(_.items.size)
          for {
            _         <- interp.run(DynamoDBQuery.putItem(tableName, item))
            equal     <- count(Maybe.some === Maybe.firstSet)
            different <- count(Maybe.some != Maybe.firstSet)
          } yield assertTrue(equal == 0, different == 1)
        }
      },
      test("updates store one inside a list or map as NULL, and replace it") {
        withSingleIdKeyTable { (tableName, interp) =>
          val table                             = DdbExprApi.Table[Nested](tableName)
          val start                             = Nested("d1", List(Set("a")), Map("k" -> Set(1)), ("p", none), Right(1))
          def updated(u: DdbUpdateExpr[Nested]) =
            interp.run(DdbExprApi.update(table)(Nested.id.partitionKey === "d1")(u)) *>
              interp.run(DdbExprApi.get(table)(Nested.id.partitionKey === "d1"))
          for {
            _        <- interp.run(DdbExprApi.put(table, start))
            emptied  <- updated(Nested.setAt(0).set(none) + Nested.keyAt("k").set(Set.empty[Int]))
            appended <- updated(Nested.sets.appendList(List(none, Set("b"))))
            refilled <- updated(Nested.setAt(0).set(Set("c")))
          } yield assertTrue(
            emptied.contains(Right(start.copy(sets = List(none), byKey = Map("k" -> Set.empty[Int])))),
            appended.flatMap(_.toOption).map(_.sets).contains(List(none, none, Set("b"))),
            refilled.flatMap(_.toOption).map(_.sets).contains(List(Set("c"), none, Set("b")))
          )
        }
      },
      putFails(
        "put fails, storing nothing, for Some(Set.empty) in a list, as NULL is None there",
        Nested("d1", Nil, Map.empty, ("p", Set("a")), Right(1), maybes = List(Some(none)))
      ),
      putFails("put fails, storing nothing, where it would read back as the default", User("u1", none)),
      test("put leaves one out of a nested record, which reads back as empty") {
        withSingleIdKeyTable { (tableName, interp) =>
          val outers = DdbExprApi.Table[Outer](tableName)
          val outer  = Outer("d1", Inner(none), List(Inner(Set("a")), Inner(none)))
          for {
            _    <- interp.run(DdbExprApi.put(outers, outer))
            back <- interp.run(DdbExprApi.get(outers)(Outer.id.partitionKey === "d1"))
          } yield assertTrue(back.contains(Right(outer)))
        }
      },
      suite("the Low-Level API")(
        test("leaves one held by an attribute out of the item") {
          withSingleIdKeyTable { (tableName, interp) =>
            for {
              _      <- interp.run(DynamoDBQuery.putItem(tableName, Item("id" -> "d1", "tags" -> none)))
              stored <- interp.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "d1")))
            } yield assertTrue(stored.contains(Item("id" -> "d1")))
          }
        },
        lowLevelFails("fails a put with one in a list")(
          DynamoDBQuery.putItem(_, Item("id" -> "d1", "l" -> List(Set("a"), none)))
        ),
        lowLevelFails("fails an update")(
          DynamoDBQuery.updateItem(_, PrimaryKey("id" -> "d1"))(ProjectionExpression.$("tags").set(none))
        ),
        lowLevelFails("fails a condition")(
          DynamoDBQuery.deleteItem(_, PrimaryKey("id" -> "d1")).where(ProjectionExpression.$("tags") === none)
        ),
        lowLevelFails("fails a query's key condition")(
          DynamoDBQuery.query(_, 10).whereKey(ProjectionExpression.$("id").partitionKey === none)
        )
      )
    ).provideSome[DynamoDbAsyncClient](envLayer)
}
