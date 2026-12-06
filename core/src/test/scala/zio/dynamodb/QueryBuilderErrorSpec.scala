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

import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.DynamoDBError.QueryBuilderError._
import zio.dynamodb.ProjectionExpression.$
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.test.Assertion._
import zio.test._

object QueryBuilderErrorSpec extends ZIOSpecDefault {

  private val table = "t"
  private val pk    = PrimaryKey("id" -> "1")
  private val item  = Item("id" -> "1")

  private def runFailure(q: DynamoDBQuery[_, _]): Throwable =
    scala.util.Try(DummyIOInterpreter.run(q).unsafeRun()).failed.get

  // Built at the top level, outside any effect: none of these may throw while building.
  private val queryWithoutKeyAndBadFilter        =
    DynamoDBQuery.query(table, 10).filter($("a..b") === 1)
  private val scanWithBadSegmentAndFilter        =
    DynamoDBQuery.scan(table, 10).filter($("a..b") === 1).segment(3, 2)
  private val transactionWithBadItemAndReturning =
    DynamoDBQuery.transactWriteItems(
      DynamoDBQuery.getItem(table, pk),
      DynamoDBQuery.updateItem(table, pk)($("n").set(1)).returning(ReturnValues.AllNew)
    )
  private val transactionWithTwoFailedItems      =
    DynamoDBQuery.transactWriteItems(
      DynamoDBQuery.fail(QueryBuilderError(new InvalidPath("first item"))),
      DynamoDBQuery.putItem(table, item),
      DynamoDBQuery.fail(QueryBuilderError(new UnencodableValue("third item")))
    )
  private val standaloneConditionCheck           =
    DynamoDBQuery.conditionCheck(table, pk)($("n") === 1)

  def spec = suite("QueryBuilderError")(
    suite("the composite")(
      test("message joins every problem's message, in order") {
        val e = QueryBuilderError(new InvalidPath("a")) ++ QueryBuilderError(new UnsupportedRequestParameter("b"))
        assertTrue(e.message == "a; b", e.getMessage == "a; b", e.problems.map(_.message) == List("a", "b"))
      },
      test("problems are equal when their kind and message are") {
        assertTrue(
          new InvalidPath("a") == new InvalidPath("a"),
          new InvalidPath("a").hashCode == new InvalidPath("a").hashCode,
          new InvalidPath("a") != new InvalidPath("b"),
          (new InvalidPath("a"): Problem) != (new UnsupportedOperation("a"): Problem),
          new InvalidPath("a").toString == "InvalidPath(a)"
        )
      },
      test("combine keeps every problem of two QueryBuilderErrors") {
        val combined = DynamoDBError.combine(
          QueryBuilderError(new InvalidPath("a")),
          QueryBuilderError(new UnsupportedRequestParameter("b"))
        )
        assert(combined)(hasProblemKinds(classOf[InvalidPath], classOf[UnsupportedRequestParameter]))
      },
      test("combine raises any other error as it is, whichever comes first") {
        val other = DynamoDBError.DecodingError("not a map")
        val qb    = QueryBuilderError(new InvalidPath("a"))
        assertTrue(DynamoDBError.combine(qb, other) == other, DynamoDBError.combine(other, qb) == other)
      }
    ),
    suite("every check on an operation is reported together, in F")(
      test("a query with no key condition and an invalid filter path") {
        assert(runFailure(queryWithoutKeyAndBadFilter))(
          hasProblemKinds(classOf[InvalidPath], classOf[MissingKeyCondition])
        )
      },
      test("a scan with an invalid segment and an invalid filter path") {
        assert(runFailure(scanWithBadSegmentAndFilter))(
          hasProblemKinds(classOf[InvalidPath], classOf[InvalidScanSegment])
        )
      },
      test("a transaction with an item it can't hold and a write with .returning") {
        assert(runFailure(transactionWithBadItemAndReturning))(
          hasProblemKinds(classOf[InvalidTransaction], classOf[UnsupportedRequestParameter])
        )
      },
      test("a transaction reports every item that failed while building") {
        assert(runFailure(transactionWithTwoFailedItems))(
          hasProblemKinds(classOf[InvalidPath], classOf[UnencodableValue])
        )
      },
      test("a conditionCheck run on its own is an invalid transaction") {
        assert(runFailure(standaloneConditionCheck))(
          hasProblem[InvalidTransaction](hasField("message", _.message, containsString("standalone")))
        )
      },
      test("a conditionCheck run on its own also reports the problems in its condition") {
        val check = DynamoDBQuery.conditionCheck(table, pk)($("a..b") === 1 && $("c[x]").attributeExists)
        assert(runFailure(check))(
          hasProblemKinds(classOf[InvalidTransaction], classOf[InvalidPath], classOf[InvalidPath])
        )
      }
    ),
    test("a .where after the query has failed still reports the condition's problems") {
      val q = DynamoDBQuery.putItem(table, item).toQuery.indexName("i").where($("a..b") === 1)
      assert(runFailure(q))(hasProblemKinds(classOf[UnsupportedRequestParameter], classOf[InvalidPath]))
    },
    test("after an unsupported request parameter, later request parameters are not reported: the operation is gone") {
      val q = DynamoDBQuery.getItem(table, pk).indexName("i").withRetryPolicy(RetryPolicy.NoRetry)
      assert(runFailure(q))(hasProblemKinds(classOf[UnsupportedRequestParameter]))
    }
  )
}
