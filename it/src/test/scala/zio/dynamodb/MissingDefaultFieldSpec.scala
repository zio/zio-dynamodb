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
import zio.test.TestAspect

// A field with a default whose attribute is missing: it reads as the default, but DynamoDB doesn't know the default.
object MissingDefaultFieldSpec extends DynamoDBLocalSpec {

  final case class Player(id: String, score: Int = 0)
  object Player extends CompanionOptics[Player] {
    implicit val schema: Schema[Player] = Schema.derived
    val id: Lens[Player, String]        = $(_.id)
    val score: Lens[Player, Int]        = $(_.score)
  }

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  private def scoreIsMissingOr(condition: DdbExpr[Player, Boolean]): DdbExpr[Player, Boolean] =
    Player.score.attributeNotExists || condition

  def spec =
    suite("A field with a default, missing from the stored item")(
      test("reads as its default, and conditions find it only with attributeNotExists") {
        withSingleIdKeyTable { (tableName, interp) =>
          val players                                       = DdbExprApi.Table[Player](tableName)
          def matching(condition: DdbExpr[Player, Boolean]) =
            interp.run(DdbExprApi.scan(players, 10).filter(condition)).map(_.items.size)
          for {
            _              <- interp.run(DynamoDBQuery.putItem(tableName, Item("id" -> "old")))
            read           <- interp.run(DdbExprApi.get(players)(Player.id.partitionKey === "old"))
            equal          <- matching(Player.score === 0)
            less           <- matching(Player.score < 10)
            equalOrMissing <- matching(scoreIsMissingOr(Player.score === 0))
            lessOrMissing  <- matching(scoreIsMissingOr(Player.score < 10))
          } yield assertTrue(
            read.contains(Right(Player("old", 0))),
            equal == 0,
            less == 0,
            equalOrMissing == 1,
            lessOrMissing == 1
          )
        }
      },
      test("add counts it as 0, where increment fails") {
        withSingleIdKeyTable { (tableName, interp) =>
          val players = DdbExprApi.Table[Player](tableName)
          val key     = Player.id.partitionKey === "old"
          for {
            _           <- interp.run(DynamoDBQuery.putItem(tableName, Item("id" -> "old")))
            incremented <- interp.run(DdbExprApi.update(players)(key)(Player.score.increment(1))).either
            _           <- interp.run(DdbExprApi.update(players)(key)(Player.score.add(1)))
            read        <- interp.run(DdbExprApi.get(players)(key))
          } yield assertTrue(incremented.isLeft, read.contains(Right(Player("old", 1))))
        }
      },
      test("is found by a plain condition when put wrote the default") {
        withSingleIdKeyTable { (tableName, interp) =>
          val players = DdbExprApi.Table[Player](tableName)
          for {
            _     <- interp.run(DdbExprApi.put(players, Player("new")))
            equal <- interp.run(DdbExprApi.scan(players, 10).filter(Player.score === 0)).map(_.items.size)
          } yield assertTrue(equal == 1)
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
