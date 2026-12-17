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

import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExpr, DdbExprApi, DdbKeyExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.test._
import zio.test.Assertion._

object DdbExprApiSpec extends ZIOSpecDefault {

  // ── Models ───────────────────────────────────────────────────────────────────

  private sealed trait Priority
  private object Priority {
    case object Low  extends Priority
    case object High extends Priority
    implicit val schema: Schema[Priority] = Schema.derived
  }

  private case class Ticket(id: String, score: Int, priority: Priority)
  private object Ticket extends CompanionOptics[Ticket] {
    implicit val schema: Schema[Ticket]  = Schema.derived
    val id: Lens[Ticket, String]         = $(_.id)
    val score: Lens[Ticket, Int]         = $(_.score)
    val priority: Lens[Ticket, Priority] = $(_.priority)
  }

  private val tickets = DdbExprApi.Table[Ticket]("tickets")

  // ── Helpers ──────────────────────────────────────────────────────────────────

  // Executes a DynamoDBQuery synchronously through DummyIOInterpreter.
  // runGetItem always returns None — exercises the not-found path in get.
  private def run[A](q: DynamoDBQuery[_, A]): A = DummyIOInterpreter.run(q).unsafeRun()

  // ── Spec ─────────────────────────────────────────────────────────────────────

  def spec = suite("DdbExprApi")(
    suite("item encoding round-trip")(
      test("codec decodes a well-formed item") {
        val codec  = Ticket.schema.deriving(zio.dynamodb.blocks.schema.DynamoDBCodecDeriver).derive
        val ticket = Ticket("t1", 42, Priority.High)
        val av     = AttributeValue.Map(
          Map(
            AttributeValue.String("id")       -> AttributeValue.String("t1"),
            AttributeValue.String("score")    -> AttributeValue.Number(BigDecimal(42)),
            AttributeValue.String("priority") -> AttributeValue.String("High")
          )
        )
        assertTrue(codec.decoder(av) == Right(ticket))
      },
      test("sealed-trait with all-no-field cases encodes as AttributeValue.String") {
        val codec  = Ticket.schema.deriving(zio.dynamodb.blocks.schema.DynamoDBCodecDeriver).derive
        val ticket = Ticket("t1", 42, Priority.High)
        val av     = codec.encoder(ticket)
        av match {
          case AttributeValue.Map(m) =>
            assertTrue(m.get(AttributeValue.String("priority")).contains(AttributeValue.String("High")))
          case other                 =>
            assertNever(s"expected Map, got $other")
        }
      }
    ),
    suite("put — encode-failure path")(
      test("put on a non-record schema (encodes to a non-Map AttributeValue) fails, not silently drops the write") {
        implicit val intSchema: Schema[Int] = Schema.int
        val q                               = DdbExprApi.put(DdbExprApi.Table[Int]("tickets"), 5)
        assert(scala.util.Try(run(q)).toEither)(
          isLeft(hasProblem[DynamoDBError.QueryBuilderError.UnencodableValue](anything))
        )
      }
    ),
    suite("get — via DummyIOInterpreter")(
      test("returns None when item is absent") {
        val q      = DdbExprApi.get(tickets)(Ticket.id.partitionKey === "t1")
        val result = run(q)
        assert(result)(isNone)
      }
      // Range expressions (sk > / between / beginsWith) on get are now a compile-time error:
      // DdbExprApi.get takes DdbKeyExpr.PrimaryKey, which KeyRange does not satisfy.
    ),
    suite("write request parameters")(
      test("capacity / metrics / withRetryPolicy compose in any order with .where / .returning") {
        val total: ReturnConsumedCapacity                                                 = ReturnConsumedCapacity.Total
        val size: ReturnItemCollectionMetrics                                             = ReturnItemCollectionMetrics.Size
        val allOld: ReturnValues                                                          = ReturnValues.AllOld
        val noItemOnFailure: ReturnValuesOnConditionCheckFailure                          =
          ReturnValuesOnConditionCheckFailure.None
        val q: DynamoDBQuery[Ticket, Option[Either[DynamoDBError.DecodingError, Ticket]]] =
          DdbExprApi
            .put(tickets, Ticket("t1", 1, Priority.Low))
            .capacity(total)
            .returning(ReturnValues.AllOld)
            .metrics(size)
            .where(Ticket.score > 0)
            .withRetryPolicy(RetryPolicy.NoRetry)
            .withoutItemOnConditionFailure
        assert(q)(
          isSubtype[WriteNode[_, _]](
            hasField[WriteNode[_, _], DynamoDBQuery[_, _]](
              "write",
              _.write,
              isSubtype[DynamoDBQuery.PutItem](
                hasField[DynamoDBQuery.PutItem, ReturnConsumedCapacity]("capacity", _.capacity, equalTo(total)) &&
                  hasField[DynamoDBQuery.PutItem, ReturnItemCollectionMetrics](
                    "itemMetrics",
                    _.itemMetrics,
                    equalTo(size)
                  ) &&
                  hasField[DynamoDBQuery.PutItem, ReturnValues]("returnValues", _.returnValues, equalTo(allOld)) &&
                  hasField[DynamoDBQuery.PutItem, Option[ConditionExpression[_]]](
                    "conditionExpression",
                    _.conditionExpression,
                    isSome(anything)
                  ) &&
                  hasField[DynamoDBQuery.PutItem, Option[ReturnValuesOnConditionCheckFailure]](
                    "returnValuesOnConditionCheckFailure",
                    _.returnValuesOnConditionCheckFailure,
                    isSome(equalTo(noItemOnFailure))
                  ) &&
                  hasField[DynamoDBQuery.PutItem, Option[RetryPolicy]]("retryPolicy", _.retryPolicy, isSome(anything))
              )
            )
          )
        ) && assertTrue(run(q).isEmpty)
      }
    ),
    suite(".where raw ConditionExpression")(
      test("must be for the table's model") {
        for {
          otherModel <- typeCheck("""
                          val ce: ConditionExpression[String] = null
                          DdbExprApi.put(tickets, Ticket("t1", 1, Priority.Low)).where(ce)
                        """)
          sameModel  <- typeCheck("""
                          val ce: ConditionExpression[Ticket] = null
                          DdbExprApi.put(tickets, Ticket("t1", 1, Priority.Low)).where(ce)
                        """)
        } yield assertTrue(otherModel.isLeft, sameModel.isRight)
      },
      test("but an untyped $ condition fits any model") {
        val q = DdbExprApi.put(tickets, Ticket("t1", 1, Priority.Low)).where(ProjectionExpression.$("score") > 0)
        assertTrue(run(q) == (()))
      }
    ),
    suite("transactWriteItems")(
      test("rejects a write with .returning: a transaction returns no items") {
        val q = DynamoDBQuery.transactWriteItems(
          DdbExprApi.put(tickets, Ticket("t1", 1, Priority.Low)).returning(ReturnValues.AllOld)
        )
        assert(scala.util.Try(run(q)).toEither)(
          isLeft(hasProblem[DynamoDBError.QueryBuilderError.UnsupportedRequestParameter](anything))
        )
      },
      test("accepts plain and conditional writes") {
        val q = DynamoDBQuery.transactWriteItems(
          DdbExprApi.put(tickets, Ticket("t1", 1, Priority.Low)),
          DdbExprApi.deleteFrom(tickets)(Ticket.id.partitionKey === "t2").where(Ticket.score > 0)
        )
        assert(scala.util.Try(run(q)).toEither)(isRight(anything))
      }
    ),
    suite("query / scan chaining")(
      test("query builds successfully with .whereKey and .filter (===)") {
        val q = DdbExprApi
          .query(tickets, 20)
          .whereKey(Ticket.id.partitionKey === "alice" && Ticket.score.sortKey > 10)
          .filter(Ticket.priority === Priority.High)
        assertTrue(q != null)
      },
      test("scan builds successfully with .filter via SchemaExpr") {
        val q = DdbExprApi
          .scan(tickets, 20)
          .filter(Ticket.score > 0)
        assertTrue(q != null)
      }
    ),
    suite(".where — condition expression on write operations")(
      suite("put.where")(
        test("put.where with DdbExpr (===) runs without error") {
          val q = DdbExprApi
            .put(tickets, Ticket("t1", 42, Priority.High))
            .where(Ticket.priority === Priority.High)
          val _ = run(q)
          assertCompletes
        },
        test("put.where with SchemaExpr (Builtin path) runs without error") {
          val q = DdbExprApi
            .put(tickets, Ticket("t1", 42, Priority.High))
            .where(Ticket.score > 0)
          val _ = run(q)
          assertCompletes
        },
        test("put.where with combined && expression runs without error") {
          val q = DdbExprApi
            .put(tickets, Ticket("t1", 42, Priority.High))
            .where((Ticket.priority === Priority.High) && (Ticket.score > 0))
          val _ = run(q)
          assertCompletes
        },
        test("put.where with attributeExists runs without error") {
          val q = DdbExprApi
            .put(tickets, Ticket("t1", 42, Priority.High))
            .where(Ticket.id.attributeExists)
          val _ = run(q)
          assertCompletes
        },
        test("put.where with Failure CE raises QueryBuilderError on run") {
          val q      = DdbExprApi
            .put(tickets, Ticket("t1", 42, Priority.High))
            .where(
              ConditionExpression
                .Failure[Ticket](new DynamoDBError.QueryBuilderError.InvalidPath("version check failed"))
            )
          val thrown = scala.util.Try(run(q)).failed.toOption
          assert(thrown)(isSome(hasProblem[DynamoDBError.QueryBuilderError.InvalidPath](anything)))
        },
        test("put.where Failure message is preserved in thrown error") {
          val q      = DdbExprApi
            .put(tickets, Ticket("t1", 42, Priority.High))
            .where(
              ConditionExpression.Failure[Ticket](new DynamoDBError.QueryBuilderError.InvalidPath("specific message"))
            )
          val thrown = scala.util.Try(run(q)).failed.toOption
          assert(thrown)(isSome(hasMessage(containsString("specific message"))))
        },
        test("multiple Failure nodes accumulate via collectFailures") {
          val ce   = ConditionExpression.Failure[Ticket](
            new DynamoDBError.QueryBuilderError.InvalidPath("err1")
          ) && ConditionExpression.Failure[Ticket](new DynamoDBError.QueryBuilderError.InvalidPath("err2"))
          val msgs = ConditionExpression.collectFailures(ce).map(_.message)
          assertTrue(msgs == List("err1", "err2"))
        }
      ),
      suite("deleteFrom.where")(
        test("deleteFrom.where with DdbExpr (===) runs without error") {
          val q = DdbExprApi
            .deleteFrom(tickets)(Ticket.id.partitionKey === "t1")
            .where(Ticket.priority === Priority.High)
          val _ = run(q)
          assertCompletes
        },
        test("deleteFrom.where with SchemaExpr runs without error") {
          val q = DdbExprApi
            .deleteFrom(tickets)(Ticket.id.partitionKey === "t1")
            .where(Ticket.score > 0)
          val _ = run(q)
          assertCompletes
        },
        test("deleteFrom.where Failure CE raises QueryBuilderError on run") {
          val q      = DdbExprApi
            .deleteFrom(tickets)(Ticket.id.partitionKey === "t1")
            .where(
              ConditionExpression
                .Failure[Ticket](new DynamoDBError.QueryBuilderError.InvalidPath("precondition failed"))
            )
          val thrown = scala.util.Try(run(q)).failed.toOption
          assert(thrown)(isSome(hasProblem[DynamoDBError.QueryBuilderError.InvalidPath](anything)))
        }
      )
    )
  )

  private def assertNever(msg: String) = assertTrue(msg == "impossible")
}
