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

import zio.dynamodb.DynamoDBError.QueryBuilderError.InvalidPath
import zio.dynamodb.ProjectionExpression.$
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.test.Assertion._
import zio.test._

object ReadBuilderSpec extends ZIOSpecDefault {

  // A read builder that turns the page into a summary; the High-Level ScanBuilder / QueryBuilder decode it instead.
  private final class PageSummary[In](read: DynamoDBQuery[In, Page[Item]])
      extends ReadBuilder[In, String](read, page => s"page of ${page.items.length}")

  private val summary: PageSummary[String]      = new PageSummary[String](DynamoDBQuery.scan("t", 10))
  private val total: ReturnConsumedCapacity     = ReturnConsumedCapacity.Total
  private def run[A](q: DynamoDBQuery[_, A]): A = DummyIOInterpreter.run(q).unsafeRun()

  def spec = suite("ReadBuilder")(
    test("running it gives the page passed through finish") {
      assertTrue(run(summary) == "page of 0")
    },
    test("a request parameter it doesn't override applies to the read, and the result still goes through finish") {
      val withCapacity = summary.capacity(total)
      assert(withCapacity)(
        isSubtype[DynamoDBQuery.Map[_, _]](
          hasField[DynamoDBQuery.Map[_, _], DynamoDBQuery[_, _]](
            "query",
            _.query,
            isSubtype[DynamoDBQuery.Scan](
              hasField[DynamoDBQuery.Scan, ReturnConsumedCapacity]("capacity", _.capacity, equalTo(total))
            )
          )
        )
      ) && assertTrue(run(withCapacity) == "page of 0")
    },
    test("it zips with a Low-Level read, and the pair's input stays the builder's") {
      val pair: DynamoDBQuery[String, (String, Page[Item])] = summary.zipPar(DynamoDBQuery.scan("t2", 10))
      assertTrue(run(pair) == (("page of 0", Page[Item](zio.blocks.chunk.Chunk.empty, None, 0, 0))))
    },
    test("it fails in F with the problems of its read, before anything is sent") {
      val badFilter = new PageSummary[Any](DynamoDBQuery.scan("t", 10).filter($("a..b") === 1))
      assert(scala.util.Try(run(badFilter)).toEither)(isLeft(hasProblemKinds(classOf[InvalidPath])))
    }
  )
}
