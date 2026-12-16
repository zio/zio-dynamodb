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

import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnsupportedRequestParameter
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.dynamodb.blocks.schema.DynamoDBCodecDeriver
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExprApi, QueryBuilder, ScanBuilder }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion._

import scala.util.Try

object ReadBuilderHighLevelSpec extends ZIOSpecDefault {

  final case class Customer(id: String, name: String)
  object Customer extends CompanionOptics[Customer] {
    implicit val schema: Schema[Customer] = Schema.derived
    val id: Lens[Customer, String]        = $(_.id)
    val name: Lens[Customer, String]      = $(_.name)
  }

  // The key field is stored as "customer_id", so a key condition or filter that skipped the codec would miss it.
  private val customers =
    DdbExprApi.Table(
      "customers",
      Customer.schema.deriving(DynamoDBCodecDeriver).modifier(Customer.id, Modifier.rename("customer_id")).derive
    )

  private val total: ReturnConsumedCapacity = ReturnConsumedCapacity.Total
  private val strong: ConsistencyMode       = ConsistencyMode.Strong
  private val lastKey: LastEvaluatedKey     = Some(PrimaryKey("customer_id" -> "c0"))

  private def run[A](q: DynamoDBQuery[_, A]): A = DummyIOInterpreter.run(q).unsafeRun()

  def spec = suite("High-Level read builders")(
    test("a query keeps the builder through every request parameter that applies, in any order") {
      val q: QueryBuilder[Customer] =
        query(customers, 10)
          .startKey(lastKey)
          .filter(Customer.name === "Ada")
          .capacity(total)
          .whereKey(Customer.id.partitionKey === "c1")
          .consistency(strong)
          .indexName("byName")
          .withRetryPolicy(RetryPolicy.NoRetry)
          .sortOrder(ascending = false)
          .selectAllAttributes
      assert(q.read)(
        isSubtype[DynamoDBQuery.Query](
          hasField[DynamoDBQuery.Query, LastEvaluatedKey]("exclusiveStartKey", _.exclusiveStartKey, equalTo(lastKey)) &&
            hasField[DynamoDBQuery.Query, Boolean]("filtered", _.filterExpression.isDefined, isTrue) &&
            hasField[DynamoDBQuery.Query, Boolean]("keyed", _.keyConditionExpr.isDefined, isTrue) &&
            hasField[DynamoDBQuery.Query, ReturnConsumedCapacity]("capacity", _.capacity, equalTo(total)) &&
            hasField[DynamoDBQuery.Query, ConsistencyMode]("consistency", _.consistency, equalTo(strong)) &&
            hasField[DynamoDBQuery.Query, Option[String]]("indexName", _.indexName, isSome(equalTo("byName"))) &&
            hasField[DynamoDBQuery.Query, Boolean]("retryPolicy", _.retryPolicy.isDefined, isTrue) &&
            hasField[DynamoDBQuery.Query, Boolean]("ascending", _.ascending, isFalse) &&
            hasField[DynamoDBQuery.Query, Option[Select]]("select", _.select, isSome(equalTo(Select.AllAttributes)))
        )
      )
    },
    test("a scan keeps the builder through every request parameter that applies, in any order") {
      val s: ScanBuilder[Customer] =
        scan(customers, 10)
          .segment(1, 4)
          .startKey(lastKey)
          .capacity(total)
          .filter(Customer.name === "Ada")
          .consistency(strong)
          .indexName("byName")
          .withRetryPolicy(RetryPolicy.NoRetry)
          .selectCount
      assert(s.read)(
        isSubtype[DynamoDBQuery.Scan](
          hasField[DynamoDBQuery.Scan, LastEvaluatedKey]("exclusiveStartKey", _.exclusiveStartKey, equalTo(lastKey)) &&
            hasField[DynamoDBQuery.Scan, Boolean]("filtered", _.filterExpression.isDefined, isTrue) &&
            hasField[DynamoDBQuery.Scan, ReturnConsumedCapacity]("capacity", _.capacity, equalTo(total)) &&
            hasField[DynamoDBQuery.Scan, ConsistencyMode]("consistency", _.consistency, equalTo(strong)) &&
            hasField[DynamoDBQuery.Scan, Option[String]]("indexName", _.indexName, isSome(equalTo("byName"))) &&
            hasField[DynamoDBQuery.Scan, Boolean]("retryPolicy", _.retryPolicy.isDefined, isTrue) &&
            hasField[DynamoDBQuery.Scan, (Int, Int)]("segment", s => (s.segment, s.totalSegments), equalTo((1, 4))) &&
            hasField[DynamoDBQuery.Scan, Option[Select]]("select", _.select, isSome(equalTo(Select.Count)))
        )
      )
    },
    test("a Low-Level condition filters a High-Level read and keeps the builder") {
      val s: ScanBuilder[Customer]              = scan(customers, 10).filter(ProjectionExpression.$("name") === "Ada")
      val q: QueryBuilder[Customer]             = query(customers, 10).filter(ProjectionExpression.$("name") === "Ada")
      // With an explicit type argument the inherited generic `filter` is chosen; it's overridden to keep the builder too.
      val explicit: ScanBuilder[Customer]       =
        scan(customers, 10).filter[Customer](ProjectionExpression.$("name") === "Ada")
      val explicitQuery: QueryBuilder[Customer] =
        query(customers, 10).filter[Customer](ProjectionExpression.$("name") === "Ada")
      assert(s.read)(
        isSubtype[DynamoDBQuery.Scan](
          hasField[DynamoDBQuery.Scan, Boolean]("filtered", _.filterExpression.isDefined, isTrue)
        )
      ) && assert(q.read)(
        isSubtype[DynamoDBQuery.Query](
          hasField[DynamoDBQuery.Query, Boolean]("filtered", _.filterExpression.isDefined, isTrue)
        )
      ) && assert(explicit.read)(
        isSubtype[DynamoDBQuery.Scan](
          hasField[DynamoDBQuery.Scan, Boolean]("filtered", _.filterExpression.isDefined, isTrue)
        )
      ) && assert(explicitQuery.read)(
        isSubtype[DynamoDBQuery.Query](
          hasField[DynamoDBQuery.Query, Boolean]("filtered", _.filterExpression.isDefined, isTrue)
        )
      )
    },
    test("a Low-Level key condition keeps the query builder, so a High-Level filter can follow it") {
      val q: QueryBuilder[Customer] =
        query(customers, 10)
          .whereKey(ProjectionExpression.$("customer_id").partitionKey === "c1")
          .filter(Customer.name === "Ada")
      assert(q.read)(
        isSubtype[DynamoDBQuery.Query](
          hasField[DynamoDBQuery.Query, Boolean]("keyed", _.keyConditionExpr.isDefined, isTrue) &&
            hasField[DynamoDBQuery.Query, Boolean]("filtered", _.filterExpression.isDefined, isTrue)
        )
      )
    },
    test("a builder runs directly, with no conversion, and gives a page of decoded items") {
      val page: Page[Either[DynamoDBError.DecodingError, Customer]] =
        run(query(customers, 10).whereKey(Customer.id.partitionKey === "c1"))
      assertTrue(page.items.isEmpty, page.lastEvaluatedKey.isEmpty)
    },
    test("a request parameter that doesn't apply still compiles and fails in F when run") {
      val scanSorted     = scan(customers, 10).sortOrder(ascending = false)
      val querySegmented =
        query(customers, 10).whereKey(Customer.id.partitionKey === "c1").segment(0, 2)
      assert(Try(run(scanSorted)).toEither)(isLeft(hasProblemKinds(classOf[UnsupportedRequestParameter]))) &&
      assert(Try(run(querySegmented)).toEither)(isLeft(hasProblemKinds(classOf[UnsupportedRequestParameter])))
    },
    test("a High-Level read zips with a Low-Level scan, and the pair's input stays the model type") {
      val pair: DynamoDBQuery[Customer, (Page[Either[DynamoDBError.DecodingError, Customer]], Page[Item])] =
        scan(customers, 10).zipPar(DynamoDBQuery.scan("other", 10))
      val (high, low)                                                                                      = run(pair)
      assertTrue(high.items.isEmpty, low.items.isEmpty)
    }
  )
}
