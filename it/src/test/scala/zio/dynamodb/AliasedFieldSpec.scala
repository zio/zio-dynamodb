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
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Optional, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExprApi, DdbUpdateExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ OpticDdbExprOps, OpticUpdateOps }
import zio.test._
import zio.test.Assertion._

// Updates of a renamed field, on an item still stored under the field's older name and on one stored under its new name.
object AliasedFieldSpec extends DynamoDBLocalSpec {

  final case class Address(@Modifier.alias("town") city: String)
  object Address {
    implicit val schema: Schema[Address] = Schema.derived
  }

  final case class Doc(
    id: String,
    @Modifier.alias("labels") @Modifier.alias("marks") tags: Set[String],
    @Modifier.alias("points") score: Int,
    @Modifier.alias("nick") name: Option[String],
    @Modifier.alias("nums") numbers: List[Int],
    address: Address,
    @Modifier.alias("site") place: Address,
    other: Int
  )
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]         = Schema.derived
    val id: Lens[Doc, String]                = $(_.id)
    val tags: Lens[Doc, Set[String]]         = $(_.tags)
    val score: Lens[Doc, Int]                = $(_.score)
    val name: Lens[Doc, Option[String]]      = $(_.name)
    val some: Optional[Doc, String]          = $(_.name.when[Some[String]].value)
    val numbers: Lens[Doc, List[Int]]        = $(_.numbers)
    def numberAt(i: Int): Optional[Doc, Int] = $(_.numbers.at(i))
    val city: Lens[Doc, String]              = $(_.address.city)
    val placeCity: Lens[Doc, String]         = $(_.place.city)
    val other: Lens[Doc, Int]                = $(_.other)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private val key = Doc.id.partitionKey === "d1"
  private val doc = Doc("d1", Set("a"), 5, Some("bob"), List(1), Address("leeds"), Address("york"), 7)
  private val old = Item(
    "id"      -> "d1",
    "labels"  -> Set("a"),
    "points"  -> 5,
    "nick"    -> "bob",
    "nums"    -> List(1),
    "address" -> Item("town" -> "leeds"),
    "site"    -> Item("town" -> "york"),
    "other"   -> 7
  )

  private final case class Outcome(
    exit: Exit[Throwable, Any],
    stored: Option[Either[DynamoDBError.DecodingError, Doc]]
  )

  // `Left`: an item as it's stored under the older names; `Right`: one written by `put`.
  private def afterUpdate(tableName: String, interp: Interpreter[Task], item: Either[Item, Doc])(
    update: DdbUpdateExpr[Doc]
  ): Task[Outcome] = {
    val docs = DdbExprApi.Table[Doc](tableName)
    for {
      _      <- item.fold(
                  i => interp.run(DynamoDBQuery.putItem(tableName, i)).unit,
                  d => interp.run(DdbExprApi.put(docs, d)).unit
                )
      exit   <- interp.run(DdbExprApi.update(docs)(key)(update)).exit
      stored <- interp.run(DdbExprApi.get(docs)(key))
    } yield Outcome(exit, stored)
  }

  private def updates(name: String, update: DdbUpdateExpr[Doc])(expected: Doc) =
    test(name) {
      withSingleIdKeyTable { (tableName, interp) =>
        for {
          fromOld <- afterUpdate(tableName, interp, Left(old))(update)
          fromNew <- afterUpdate(tableName, interp, Right(doc))(update)
        } yield assertTrue(
          fromOld.exit.isSuccess,
          fromNew.exit.isSuccess,
          fromOld.stored.contains(Right(expected)),
          fromNew.stored.contains(Right(expected))
        )
      }
    }

  private def leavesOldItemAlone(name: String, update: DdbUpdateExpr[Doc])(error: Assertion[Throwable]) =
    test(name) {
      withSingleIdKeyTable { (tableName, interp) =>
        afterUpdate(tableName, interp, Left(old))(update).map { outcome =>
          assert(outcome.exit)(fails(error)) && assertTrue(outcome.stored.contains(Right(doc)))
        }
      }
    }

  def spec =
    suite("High-Level updates of a field with an alias")(
      updates("set", Doc.score.set(9))(doc.copy(score = 9)),
      updates("set, with two aliases", Doc.tags.set(Set("b")))(doc.copy(tags = Set("b"))),
      updates("set to an empty set", Doc.tags.set(Set.empty[String]))(doc.copy(tags = Set.empty)),
      updates("set to None", Doc.name.set(None))(doc.copy(name = None)),
      updates("set inside Some", Doc.some.set("ann"))(doc.copy(name = Some("ann"))),
      updates("set to another field", Doc.score.set(Doc.other))(doc.copy(score = 7)),
      updates("set in a nested record", Doc.city.set("york"))(doc.copy(address = Address("york"))),
      updates("remove", Doc.name.remove)(doc.copy(name = None)),
      updates("several at once", Doc.score.set(9) + Doc.name.remove + Doc.other.increment(1) + Doc.tags.set(Set("b")))(
        doc.copy(score = 9, name = None, other = 8, tags = Set("b"))
      ),
      leavesOldItemAlone("setIfNotExists isn't sent", Doc.score.setIfNotExists(9))(
        isSubtype[QueryBuilderError](anything)
      ),
      leavesOldItemAlone("add isn't sent", Doc.score.add(1))(isSubtype[QueryBuilderError](anything)),
      leavesOldItemAlone("addSet isn't sent", Doc.tags.addSet(Set("b")))(isSubtype[QueryBuilderError](anything)),
      leavesOldItemAlone("deleteFromSet isn't sent", Doc.tags.deleteFromSet(Set("a")))(
        isSubtype[QueryBuilderError](anything)
      ),
      leavesOldItemAlone("increment fails", Doc.score.increment(1))(anything),
      leavesOldItemAlone("appendList fails", Doc.numbers.appendList(List(2)))(anything),
      leavesOldItemAlone("set of a list element fails", Doc.numberAt(0).set(2))(anything),
      leavesOldItemAlone("remove of a list element fails", Doc.numbers.remove(0))(anything),
      leavesOldItemAlone("copying from it fails", Doc.other.set(Doc.score))(anything),
      leavesOldItemAlone("set inside a renamed record fails", Doc.placeCity.set("bath"))(anything),
      leavesOldItemAlone("remove inside a renamed record fails", Doc.placeCity.remove)(anything)
    ).provideSome[DynamoDbAsyncClient](envLayer)
}
