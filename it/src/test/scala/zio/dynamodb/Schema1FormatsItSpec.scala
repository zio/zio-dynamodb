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
import zio.dynamodb.ProjectionExpression.$
import zio.test._
import zio.test.TestAspect

import java.time.Instant

// An item stored the way 2.x's Low-Level API stored it, against DynamoDB Local: with `Schema1Formats` imported, keys,
// key conditions and conditions match it and updates keep its form; without it, they don't match.
object Schema1FormatsItSpec extends DynamoDBLocalSpec {

  private val level: Byte       = 7
  private val levels: Set[Byte] = Set[Byte](1, 2, 3)
  private val created: Instant  = Instant.parse("2026-01-01T00:00:00Z")
  private val updated: Instant  = Instant.parse("2026-01-01T00:00:00.120Z")
  private val later: Instant    = Instant.parse("2026-01-02T00:00:00.500Z")

  // The `year` sort key of `withIdAndYearKeyTable` holds the Instant.
  private val storedBy2x: Item = Item(
    "id"        -> "d1",
    "year"      -> (AttributeValue.String("2026-01-01T00:00:00Z"): AttributeValue),
    "level"     -> (AttributeValue.Binary(Array(level)): AttributeValue),
    "levels"    -> (AttributeValue.Binary(levels): AttributeValue),
    "updatedAt" -> (AttributeValue.String("2026-01-01T00:00:00.120Z"): AttributeValue)
  )

  private val envLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  def spec =
    suite("Schema1Formats, against DynamoDB Local")(
      test("with the import, an item stored by 2.x is found by key and read back") {
        import Schema1Formats._
        withIdAndYearKeyTable { (table, interpreter) =>
          for {
            _    <- interpreter.run(DynamoDBQuery.putItem(table, storedBy2x))
            item <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "d1", "year" -> created)))
            page <- interpreter.run(
                      DynamoDBQuery
                        .query(table, limit = 10)
                        .whereKey($("id").partitionKey === "d1" && $("year").sortKey === created)
                    )
            values = item.map(i => (i.get[Byte]("level"), i.get[Set[Byte]]("levels"), i.get[Instant]("updatedAt")))
          } yield assertTrue(
            values.contains((Right(level), Right(levels), Right(updated))),
            page.items.length == 1
          )
        }
      },
      test("with the import, conditions match it and an update keeps the 2.x form") {
        import Schema1Formats._
        withIdAndYearKeyTable { (table, interpreter) =>
          val key = PrimaryKey("id" -> "d1", "year" -> created)
          for {
            _      <- interpreter.run(DynamoDBQuery.putItem(table, storedBy2x))
            _      <- interpreter.run(
                        DynamoDBQuery
                          .updateItem(table, key)($("updatedAt").set(later))
                          .where($("level") === level && $("levels") === levels && $("updatedAt") === updated)
                      )
            stored <- interpreter.run(DynamoDBQuery.getItem(table, key))
          } yield assertTrue(stored.flatMap(_.map.get("updatedAt")).contains(AttributeValue.String(later.toString)))
        }
      },
      test("without the import, the same key doesn't find it") {
        withIdAndYearKeyTable { (table, interpreter) =>
          for {
            _    <- interpreter.run(DynamoDBQuery.putItem(table, storedBy2x))
            item <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "d1", "year" -> created)))
          } yield assertTrue(item.isEmpty)
        }
      }
    ).provideSome[DynamoDbAsyncClient](envLayer) @@ TestAspect.sequential
}
