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
import zio.dynamodb.ProjectionExpression.$
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.{ schemaExprToDdbExpr, OpticUpdateOps }
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion.{ anything, equalTo, hasField, isLeft, isNone, isSome, isSubtype }

object TransactionSpec extends DynamoDBLocalSpec {

  private val zioEnvLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  // Model for transactWriteItemsHlTests below — transactWriteItems(items: DynamoDBQuery[_, _]*)
  // accepts High-Level put/update/deleteFrom/conditionCheck values (DynamoDBQuery[Account, _])
  // alongside Low-Level constructors.
  private case class Account(id: String, balance: Int, status: String)
  private object Account extends CompanionOptics[Account] {
    implicit val schema: Schema[Account] = Schema.derived
    val id: Lens[Account, String]        = $(_.id)
    val balance: Lens[Account, Int]      = $(_.balance)
    val status: Lens[Account, String]    = $(_.status)
  }

  // ---------------------------------------------------------------------------
  // transactWriteItems accepting High-Level values
  // ---------------------------------------------------------------------------

  private val transactWriteItemsHlTests: Spec[DynamoDBEnv, Throwable] =
    suite("transactWriteItems with High-Level values")(
      test("HL put + HL update, mixed with a LL deleteItem, all commit atomically") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Account](tableName)
          for {
            _       <- interpreter.run(DdbExprApi.put(table, Account("keep", 0, "open")))
            _       <- interpreter.run(DynamoDBQuery.putItem(tableName, Item("id" -> "drop")))
            _       <- interpreter.run(
                         DynamoDBQuery.transactWriteItems(
                           DdbExprApi.put(table, Account("new", 100, "open")),
                           DdbExprApi.update(table)(Account.id.partitionKey === "keep")(Account.balance.set(42)),
                           DynamoDBQuery.deleteItem(tableName, PrimaryKey("id" -> "drop"))
                         )
                       )
            written <- interpreter.run(DdbExprApi.get(table)(Account.id.partitionKey === "new"))
            updated <- interpreter.run(DdbExprApi.get(table)(Account.id.partitionKey === "keep"))
            deleted <- interpreter.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "drop")))
          } yield assertTrue(
            written.contains(Right(Account("new", 100, "open"))),
            updated.contains(Right(Account("keep", 42, "open"))),
            deleted.isEmpty
          )
        }
      },
      test("HL deleteFrom removes the item, mixed with a LL putItem, all commit atomically") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Account](tableName)
          for {
            _       <- interpreter.run(DdbExprApi.put(table, Account("remove-me", 0, "open")))
            _       <- interpreter.run(
                         DynamoDBQuery.transactWriteItems(
                           DdbExprApi.deleteFrom(table)(Account.id.partitionKey === "remove-me"),
                           DynamoDBQuery.putItem(tableName, Item("id" -> "added"))
                         )
                       )
            removed <- interpreter.run(DdbExprApi.get(table)(Account.id.partitionKey === "remove-me"))
            added   <- interpreter.run(DynamoDBQuery.getItem(tableName, PrimaryKey("id" -> "added")))
          } yield assertTrue(
            removed.isEmpty,
            added.isDefined
          )
        }
      },
      test("HL conditionCheck guards the transaction: condition true — the HL put proceeds") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Account](tableName)
          for {
            _      <- interpreter.run(DdbExprApi.put(table, Account("guard", 0, "open")))
            _      <- interpreter.run(
                        DynamoDBQuery.transactWriteItems(
                          DdbExprApi.conditionCheck(table)(Account.id.partitionKey === "guard")(
                            Account.status === "open"
                          ),
                          DdbExprApi.put(table, Account("gated", 1, "open"))
                        )
                      )
            result <- interpreter.run(DdbExprApi.get(table)(Account.id.partitionKey === "gated"))
          } yield assertTrue(result.contains(Right(Account("gated", 1, "open"))))
        }
      },
      test("HL conditionCheck guards the transaction: condition false — whole transaction cancelled") {
        withSingleIdKeyTable { (tableName, interpreter) =>
          val table = DdbExprApi.Table[Account](tableName)
          for {
            _          <- interpreter.run(DdbExprApi.put(table, Account("guard", 0, "closed")))
            result     <- interpreter
                            .run(
                              DynamoDBQuery.transactWriteItems(
                                DdbExprApi.conditionCheck(table)(Account.id.partitionKey === "guard")(
                                  Account.status === "open"
                                ),
                                DdbExprApi.put(table, Account("should-not-write", 1, "open"))
                              )
                            )
                            .either
            notWritten <- interpreter.run(DdbExprApi.get(table)(Account.id.partitionKey === "should-not-write"))
          } yield assert(result)(isLeft(isSubtype[DynamoDBError.TransactionCancelled](anything))) &&
            assert(notWritten)(isNone)
        }
      }
    )

  // ---------------------------------------------------------------------------
  // transactGetItems happy paths
  // ---------------------------------------------------------------------------

  private val transactGetTests: Spec[DynamoDBEnv, Throwable] =
    suite("transactGetItems")(
      test("reads two existing items — results match what was put, in order") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _       <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "a", "v" -> 1)))
            _       <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "b", "v" -> 2)))
            results <- interpreter.run(
                         DynamoDBQuery.transactGetItems(
                           DynamoDBQuery.GetItem(table, PrimaryKey("id" -> "a")),
                           DynamoDBQuery.GetItem(table, PrimaryKey("id" -> "b"))
                         )
                       )
          } yield assertTrue(
            results(0).contains(Item("id" -> "a", "v" -> 1)) &&
              results(1).contains(Item("id" -> "b", "v" -> 2))
          )
        }
      },
      test("item not found → None at that position; existing item → Some with correct content") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _       <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "present", "v" -> 7)))
            results <- interpreter.run(
                         DynamoDBQuery.transactGetItems(
                           DynamoDBQuery.GetItem(table, PrimaryKey("id" -> "present")),
                           DynamoDBQuery.GetItem(table, PrimaryKey("id" -> "absent"))
                         )
                       )
          } yield assertTrue(
            results(0).contains(Item("id" -> "present", "v" -> 7)) &&
              results(1).isEmpty
          )
        }
      }
    )

  // ---------------------------------------------------------------------------
  // transactWriteItems happy paths
  // ---------------------------------------------------------------------------

  private val transactWriteTests: Spec[DynamoDBEnv, Throwable] =
    suite("transactWriteItems")(
      test("puts two items atomically — both readable with correct content after") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _  <- interpreter.run(
                    DynamoDBQuery.transactWriteItems(
                      DynamoDBQuery.putItem(table, Item("id" -> "tx-a", "v" -> 1)),
                      DynamoDBQuery.putItem(table, Item("id" -> "tx-b", "v" -> 2))
                    )
                  )
            ra <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "tx-a")))
            rb <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "tx-b")))
          } yield assertTrue(
            ra.contains(Item("id" -> "tx-a", "v" -> 1)) &&
              rb.contains(Item("id" -> "tx-b", "v" -> 2))
          )
        }
      },
      test("update + delete atomically — updated item exists, deleted item gone") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _       <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "keep", "v" -> 0)))
            _       <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "drop")))
            _       <- interpreter.run(
                         DynamoDBQuery.transactWriteItems(
                           DynamoDBQuery.updateItem(table, PrimaryKey("id" -> "keep"))($("v").set(42)),
                           DynamoDBQuery.deleteItem(table, PrimaryKey("id" -> "drop"))
                         )
                       )
            kept    <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "keep")))
            dropped <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "drop")))
          } yield assertTrue(
            kept.contains(Item("id" -> "keep", "v" -> 42)) &&
              dropped.isEmpty
          )
        }
      },
      test("condition check passes — write proceeds") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _ <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "guarded", "status" -> "open")))
            _ <- interpreter.run(
                   DynamoDBQuery.transactWriteItems(
                     DynamoDBQuery.conditionCheck(table, PrimaryKey("id" -> "guarded"))($("status") === "open"),
                     DynamoDBQuery.putItem(table, Item("id" -> "new-item"))
                   )
                 )
            r <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "new-item")))
          } yield assertTrue(r.contains(Item("id" -> "new-item")))
        }
      },
      test("idempotency: same clientRequestToken produces same result on replay") {
        withSingleIdKeyTable { (table, interpreter) =>
          val token = java.util.UUID.randomUUID().toString
          val tx    = DynamoDBQuery
            .transactWriteItems(
              DynamoDBQuery.putItem(table, Item("id" -> "idem", "v" -> 1))
            )
            .withClientRequestToken(token)
          for {
            _ <- interpreter.run(tx)
            _ <- interpreter.run(tx) // replay with same token
            r <- interpreter.run(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "idem")))
          } yield assertTrue(r.contains(Item("id" -> "idem", "v" -> 1)))
        }
      }
    )

  // ---------------------------------------------------------------------------
  // transactWriteItems error paths
  // ---------------------------------------------------------------------------

  private val transactWriteErrorTests: Spec[DynamoDBEnv, Throwable] =
    suite("transactWriteItems error paths")(
      test("conditionCheck.withoutItemOnConditionFailure: the cancellation reason carries no item") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _      <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "locked", "status" -> "closed")))
            result <- interpreter
                        .run(
                          DynamoDBQuery.transactWriteItems(
                            DynamoDBQuery
                              .conditionCheck(table, PrimaryKey("id" -> "locked"))($("status") === "open")
                              .withoutItemOnConditionFailure
                          )
                        )
                        .either
          } yield assert(result)(
            isLeft(
              isSubtype[DynamoDBError.TransactionCancelled](
                hasField("reasons(0).item", (tc: DynamoDBError.TransactionCancelled) => tc.reasons(0).item, isNone)
              )
            )
          )
        }
      },
      test("failed condition check → error message contains TransactionCancelled and ConditionalCheckFailed") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _      <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "locked", "status" -> "closed")))
            result <- interpreter
                        .run(
                          DynamoDBQuery.transactWriteItems(
                            // condition requires status=open but it's closed → will fail
                            DynamoDBQuery.conditionCheck(table, PrimaryKey("id" -> "locked"))($("status") === "open"),
                            DynamoDBQuery.putItem(table, Item("id" -> "should-not-write"))
                          )
                        )
                        .either
          } yield assert(result)(
            // DynamoDB returns one reason per action: conditionCheck failed, putItem was not attempted ("None")
            isLeft(
              isSubtype[DynamoDBError.TransactionCancelled](
                hasField(
                  "reasons.length",
                  (tc: DynamoDBError.TransactionCancelled) => tc.reasons.length,
                  equalTo(2)
                ) &&
                  hasField[DynamoDBError.TransactionCancelled, DynamoDBError.CancellationCode](
                    "reasons(0).code",
                    _.reasons(0).code,
                    equalTo(DynamoDBError.CancellationCode.ConditionalCheckFailed)
                  ) &&
                  hasField(
                    "reasons(0).item",
                    (tc: DynamoDBError.TransactionCancelled) => tc.reasons(0).item,
                    isSome(anything) // conditionCheck returns the item on failure by default
                  ) &&
                  hasField[DynamoDBError.TransactionCancelled, DynamoDBError.CancellationCode](
                    "reasons(1).code",
                    _.reasons(1).code,
                    equalTo(DynamoDBError.CancellationCode.NoError)
                  )
              )
            )
          )
        }
      },
      test("failed condition with AllOld — cancellation reason message reflects attempted write was rejected") {
        withSingleIdKeyTable { (table, interpreter) =>
          for {
            _      <- interpreter.run(DynamoDBQuery.putItem(table, Item("id" -> "item", "v" -> 0)))
            result <- interpreter
                        .run(
                          DynamoDBQuery.transactWriteItems(
                            DynamoDBQuery
                              .updateItem(table, PrimaryKey("id" -> "item"))($("v").set(1))
                              .where($("v") === 999) // impossible condition
                          )
                        )
                        .either
          } yield assert(result)(
            isLeft(
              isSubtype[DynamoDBError.TransactionCancelled](
                hasField(
                  "reasons.length",
                  (tc: DynamoDBError.TransactionCancelled) => tc.reasons.length,
                  equalTo(1)
                ) &&
                  hasField[DynamoDBError.TransactionCancelled, DynamoDBError.CancellationCode](
                    "reasons(0).code",
                    _.reasons(0).code,
                    equalTo(DynamoDBError.CancellationCode.ConditionalCheckFailed)
                  ) &&
                  hasField(
                    "reasons(0).item",
                    (tc: DynamoDBError.TransactionCancelled) => tc.reasons(0).item,
                    isSome(anything)
                  )
              )
            )
          )
        }
      }
    )

  def spec = suite("TransactionSpec")(
    suite("ZIO interpreter")(
      transactGetTests,
      transactWriteTests,
      transactWriteItemsHlTests,
      transactWriteErrorTests
    )
      .provideSome[DynamoDbAsyncClient](zioEnvLayer),
    suite("Direct interpreter")(
      transactGetTests,
      transactWriteTests,
      transactWriteItemsHlTests,
      transactWriteErrorTests
    )
      .provideSome[DynamoDbAsyncClient](directEnvLayer)
  )
}
