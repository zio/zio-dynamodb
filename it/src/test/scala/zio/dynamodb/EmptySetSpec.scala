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
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnencodableValue
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticDdbExprOps, OpticUpdateOps, SchemaExprBoolBridge }
import zio.test._
import zio.test.Assertion._

// DynamoDB can't store an empty set, so a field holding one is left out of the item.
object EmptySetSpec extends DynamoDBLocalSpec {

  final case class Doc(id: String, tags: Set[String], sets: List[Set[String]], byKey: Map[String, Set[Int]])
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc] = Schema.derived
    val id: Lens[Doc, String]        = $(_.id)
    val tags: Lens[Doc, Set[String]] = $(_.tags)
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
      putFails("put fails, storing nothing, for an empty set in a list", empty.copy(sets = List(Set("a"), none))),
      putFails(
        "put fails, storing nothing, for an empty set in a map",
        empty.copy(byKey = Map("leeds" -> Set.empty[Int]))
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
