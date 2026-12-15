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
import zio.blocks.chunk.Chunk
import zio.test._
import zio.test.Assertion.{ anything, containsString, equalTo, hasField, isLeft, isSubtype }

import java.util.UUID

object BatchSpec extends DynamoDBLocalSpec {

  private def withTable(
    interp: AbstractInterpreter[Task]
  )(
    f: (String, AbstractInterpreter[Task]) => ZIO[Any, Throwable, TestResult]
  ): Task[TestResult] =
    ZIO.scoped {
      for {
        tableName <- ZIO.succeed(s"test-bu-${UUID.randomUUID()}")
        _         <- interp.run(singleIdKeyTable(tableName))
        _         <- ZIO.addFinalizer(interp.run(DynamoDBQuery.deleteTable(tableName)).orDie)
        result    <- f(tableName, interp)
      } yield result
    }

  def spec = suite("Batch IT")(
    test("an empty batch get or write is Complete: DynamoDB rejects an empty batch, so none is sent") {
      for {
        client <- ZIO.service[DynamoDbAsyncClient]
        interp = ZioInterpreter.fromAsyncClient(client)
        result <- withTable(interp) { (table, interp) =>
                    for {
                      get   <- interp.run(
                                 DynamoDBQuery.batchGetItem(List.empty[String])(id =>
                                   DynamoDBQuery.getItem(table, PrimaryKey("id" -> id))
                                 )
                               )
                      write <- interp.run(
                                 DynamoDBQuery.batchWriteItem(List.empty[String])(id =>
                                   DynamoDBQuery.deleteItem(table, PrimaryKey("id" -> id))
                                 )
                               )
                    } yield assertTrue(
                      get.items.isEmpty,
                      get.outcome == Batch.BatchOutcome.Complete,
                      write.outcome == Batch.BatchOutcome.Complete
                    )
                  }
      } yield result
    },
    suite("BatchWriteItem")(
      test("returns Complete when all items processed") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val items = List(
                        Item("id" -> "a", "v" -> 1),
                        Item("id" -> "b", "v" -> 2),
                        Item("id" -> "c", "v" -> 3)
                      )
                      interp
                        .run(
                          DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i))
                        )
                        .map(r => assertTrue(r.outcome == Batch.BatchOutcome.Complete))
                    }
        } yield result
      },

      test("written items are retrievable individually") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val items = List(Item("id" -> "x", "v" -> 10), Item("id" -> "y", "v" -> 20))
                      for {
                        _  <- interp.run(
                                DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i))
                              )
                        rx <- interp.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "x")))
                        ry <- interp.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "y")))
                      } yield assertTrue(
                        rx.contains(Item("id" -> "x", "v" -> 10)) &&
                          ry.contains(Item("id" -> "y", "v" -> 20))
                      )
                    }
        } yield result
      },

      test("duplicate key in the same call surfaces as BatchOutcome.Failed, not a silent collapse") {
        // AWS rejects a duplicate key within one BatchWriteItem call with a 400
        // DynamoDbException; batch ops surface that as a BatchOutcome.Failed value, not a
        // failed effect.
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val items = List(Item("id" -> "dup", "v" -> 1), Item("id" -> "dup", "v" -> 2))
                      interp
                        .run(DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i)))
                        .map(result =>
                          assert(result.outcome)(
                            isSubtype[Batch.BatchOutcome.Failed[_]](
                              hasField("cause message", _.cause.getMessage, containsString("duplicates"))
                            )
                          )
                        )
                    }
        } yield result
      },

      test("a key repeated in a batch get fails in F before anything is sent, rather than as Failed from DynamoDB") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      interp
                        .run(
                          DynamoDBQuery.batchGetItem(List("dup", "dup"))(id =>
                            DynamoDBQuery.getItem(table, PrimaryKey("id" -> id))
                          )
                        )
                        .either
                        .map(result =>
                          assert(result)(
                            isLeft(isSubtype[DynamoDBError.QueryBuilderError](anything)) &&
                              isLeft(
                                hasField(
                                  "message",
                                  (e: Throwable) => e.getMessage,
                                  containsString("appears more than once")
                                )
                              )
                          )
                        )
                    }
        } yield result
      },

      test("batch delete removes all targeted items") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val items = List(Item("id" -> "d1"), Item("id" -> "d2"))
                      val keys  = List(PrimaryKey("id" -> "d1"), PrimaryKey("id" -> "d2"))
                      for {
                        _   <- interp.run(
                                 DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i))
                               )
                        _   <- interp.run(
                                 DynamoDBQuery.batchWriteItem(keys)(k => DynamoDBQuery.deleteItem(table, k))
                               )
                        rd1 <- interp.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "d1")))
                        rd2 <- interp.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "d2")))
                      } yield assertTrue(rd1.isEmpty && rd2.isEmpty)
                    }
        } yield result
      }
    ),

    suite("BatchGetItem")(
      test("returns Complete when all items exist") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val ids   = List("p", "q", "r")
                      val items = ids.map(id => Item("id" -> id))
                      for {
                        _      <- interp.run(
                                    DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i))
                                  )
                        result <-
                          interp.run(
                            DynamoDBQuery.batchGetItem(ids)(id => DynamoDBQuery.GetItem(table, PrimaryKey("id" -> id)))
                          )
                      } yield assertTrue(result.outcome == Batch.BatchOutcome.Complete)
                    }
        } yield result
      },

      test("all requested items are present in the response") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val ids   = List("m", "n")
                      val items = ids.map(id => Item("id" -> id, "score" -> 42))
                      for {
                        _      <- interp.run(
                                    DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i))
                                  )
                        result <-
                          interp.run(
                            DynamoDBQuery.batchGetItem(ids)(id => DynamoDBQuery.GetItem(table, PrimaryKey("id" -> id)))
                          )
                      } yield assertTrue(
                        result.outcome == Batch.BatchOutcome.Complete,
                        result.items.getOrElse(table, Chunk.empty).size == 2
                      )
                    }
        } yield result
      },

      test("strongly consistent gets read back items just written") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val ids   = List("s1", "s2")
                      val items = ids.map(id => Item("id" -> id, "score" -> 7))
                      for {
                        _      <- interp.run(DynamoDBQuery.batchWriteItem(items)(i => DynamoDBQuery.putItem(table, i)))
                        result <-
                          interp.run(
                            DynamoDBQuery.batchGetItem(ids)(id =>
                              DynamoDBQuery.getItem(table, PrimaryKey("id" -> id)).consistency(ConsistencyMode.Strong)
                            )
                          )
                      } yield assertTrue(
                        result.outcome == Batch.BatchOutcome.Complete,
                        result.items.getOrElse(table, Chunk.empty).size == 2
                      )
                    }
        } yield result
      },
      test("gets from two tables in one batch come back grouped by table") {
        sealed trait Lookup
        final case class Order(id: String)    extends Lookup
        final case class Customer(id: String) extends Lookup
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (orders, interp) =>
                      withTable(interp) { (customers, interp) =>
                        val lookups: List[Lookup] = List(Order("o1"), Customer("c1"), Order("o2"))
                        for {
                          _      <- interp.run(DynamoDBQuery.batchWriteItem(lookups) {
                                      case Order(id)    => DynamoDBQuery.putItem(orders, Item("id" -> id))
                                      case Customer(id) => DynamoDBQuery.putItem(customers, Item("id" -> id))
                                    })
                          result <- interp.run(DynamoDBQuery.batchGetItem(lookups) {
                                      case Order(id)    => DynamoDBQuery.getItem(orders, PrimaryKey("id" -> id))
                                      case Customer(id) => DynamoDBQuery.getItem(customers, PrimaryKey("id" -> id))
                                    })
                        } yield assertTrue(
                          result.outcome == Batch.BatchOutcome.Complete,
                          result.items.map { case (table, items) => table -> items.size } == Map(
                            orders    -> 2,
                            customers -> 1
                          )
                        )
                      }
                    }
        } yield result
      },
      test("absent keys return Complete with empty responses") {
        for {
          client <- ZIO.service[DynamoDbAsyncClient]
          interp = ZioInterpreter.fromAsyncClient(client)
          result <- withTable(interp) { (table, interp) =>
                      val ids = List("ghost-1", "ghost-2")
                      interp
                        .run(
                          DynamoDBQuery.batchGetItem(ids)(id => DynamoDBQuery.GetItem(table, PrimaryKey("id" -> id)))
                        )
                        .map(r => assertTrue(r.outcome == Batch.BatchOutcome.Complete))
                    }
        } yield result
      }
    )
  )
}
