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
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.test._

object EmptyListAndMapSpec extends DynamoDBLocalSpec {

  final case class Doc(id: String, lines: List[String], counts: Map[String, Int])
  object Doc extends CompanionOptics[Doc] {
    implicit val schema: Schema[Doc]        = Schema.derived
    val id: Lens[Doc, String]               = $(_.id)
    val lines: Lens[Doc, List[String]]      = $(_.lines)
    val counts: Lens[Doc, Map[String, Int]] = $(_.counts)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec =
    suite("An empty list and an empty map")(
      test("written by put are matched by conditions") {
        withSingleIdKeyTable { (tableName, interp) =>
          val docs                                       = DdbExprApi.Table[Doc](tableName)
          def matching(condition: DdbExpr[Doc, Boolean]) =
            interp.run(DdbExprApi.scan(docs, 10).filter(condition)).map(_.items.size)
          for {
            _        <- interp.run(DdbExprApi.put(docs, Doc("d1", Nil, Map.empty)))
            list     <- matching(Doc.lines === List.empty[String])
            notList  <- matching(Doc.lines != List.empty[String])
            listSize <- matching(Doc.lines.size === 0)
            map      <- matching(Doc.counts === Map.empty[String, Int])
            mapSize  <- matching(Doc.counts.size === 0)
          } yield assertTrue(list == 1, notList == 0, listSize == 1, map == 1, mapSize == 1)
        }
      },
      test("written by put can be appended to") {
        withSingleIdKeyTable { (tableName, interp) =>
          val docs = DdbExprApi.Table[Doc](tableName)
          val key  = Doc.id.partitionKey === "d1"
          for {
            _    <- interp.run(DdbExprApi.put(docs, Doc("d1", Nil, Map.empty)))
            _    <- interp.run(DdbExprApi.update(docs)(key)(Doc.lines.appendList(List("a"))))
            read <- interp.run(DdbExprApi.get(docs)(key))
          } yield assertTrue(read.contains(Right(Doc("d1", List("a"), Map.empty))))
        }
      },
      test("read back from a missing attribute, which only attributeNotExists matches") {
        withSingleIdKeyTable { (tableName, interp) =>
          val docs                                       = DdbExprApi.Table[Doc](tableName)
          def matching(condition: DdbExpr[Doc, Boolean]) =
            interp.run(DdbExprApi.scan(docs, 10).filter(condition)).map(_.items.size)
          for {
            _              <- interp.run(DynamoDBQuery.putItem(tableName, Item("id" -> "d1")))
            read           <- interp.run(DdbExprApi.get(docs)(Doc.id.partitionKey === "d1"))
            empty          <- matching(Doc.lines === List.empty[String])
            emptyOrMissing <- matching(Doc.lines.attributeNotExists || Doc.lines === List.empty[String])
          } yield assertTrue(read.contains(Right(Doc("d1", Nil, Map.empty))), empty == 0, emptyOrMissing == 1)
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer)
}
