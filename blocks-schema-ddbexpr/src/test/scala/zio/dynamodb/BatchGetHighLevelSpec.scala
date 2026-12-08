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

import zio.blocks.chunk.Chunk
import zio.blocks.schema.{ CompanionOptics, Lens, Modifier, Schema }
import zio.dynamodb.DynamoDBError.QueryBuilderError.InvalidPath
import zio.dynamodb.DynamoDBQuery.BatchGetItem
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.test._
import zio.test.Assertion._

import scala.concurrent.duration._
import scala.util.Try

object BatchGetHighLevelSpec extends ZIOSpecDefault {

  final case class Customer(id: String, name: String)
  object Customer extends CompanionOptics[Customer] {
    implicit val schema: Schema[Customer] = Schema.derived
    val id: Lens[Customer, String]        = $(_.id)
    val name: Lens[Customer, String]      = $(_.name)
  }

  // The key field is stored as "customer_id" - a hand-written PrimaryKey("id" -> ...) would miss it.
  private val customers =
    DdbExprApi.Table(
      "customers",
      Customer.schema.deriving(DynamoDBCodecDeriver).modifier(Customer.id, Modifier.rename("customer_id")).derive
    )

  private val ada                                      = Customer("c1", "Ada")
  private val adaItem                                  = Item("customer_id" -> "c1", "name" -> "Ada")
  private val c1                                       = zio.dynamodb.PrimaryKey("customer_id" -> "c1")
  private val c2                                       = zio.dynamodb.PrimaryKey("customer_id" -> "c2")
  private val boom                                     = new RuntimeException("boom")
  private val byId                                     = (id: String) => Customer.id.partitionKey === id
  private def leftover(keys: zio.dynamodb.PrimaryKey*) = Map(
    "customers" -> BatchGetItem.TableGet(keys.toSet, Set.empty)
  )

  private def run[A](
    q: DynamoDBQuery[_, A],
    responses: Either[Throwable, BatchGetItem.Response]*
  ): (A, CannedItemInterpreter) = {
    val interp = new CannedItemInterpreter(None, responses.toList)
    (interp.run(q.asInstanceOf[DynamoDBQuery[Any, A]]).unsafeRun(), interp)
  }

  private def sentKeys(interp: CannedItemInterpreter): List[Set[zio.dynamodb.PrimaryKey]] =
    interp.requests.collect { case b: BatchGetItem =>
      b.requestItems.get("customers").fold(Set.empty[zio.dynamodb.PrimaryKey])(_.keysSet)
    }

  def spec = suite("batch gets with the High-Level API")(
    test("a High-Level get doesn't compile in batchGetItem: the batch returns raw items, not decoded ones") {
      for {
        inBatch <-
          typeCheck("DynamoDBQuery.batchGetItem(List(\"c1\"))(id => get(customers)(Customer.id.partitionKey === id))")
        // control: the get compiles on its own, so the callback type is what rejects it
        alone   <- typeCheck("get(customers)(Customer.id.partitionKey === \"c1\")")
      } yield assert(inBatch)(isLeft(containsString("GetItem"))) && assertTrue(alone.isRight)
    },
    suite("batchGet")(
      test("keys resolve through the table's codec, including the renamed key; a duplicate key is read once") {
        val (_, interp) = run(batchGet(customers)(List("c1", "c2", "c1").map(byId)), Right(BatchGetItem.Response()))
        assertTrue(sentKeys(interp) == List(Set(c1, c2)))
      },
      test("it asks for the same attributes as a High-Level get") {
        val (_, batchInterp) = run(batchGet(customers)(List(byId("c1"))), Right(BatchGetItem.Response()))
        val (_, getInterp)   = run(get(customers)(byId("c1")))
        val batchProjections = batchInterp.requests.collect { case b: BatchGetItem =>
          b.requestItems.get("customers").map(_.projectionExpressionSet)
        }
        val getProjections   = getInterp.requests.collect { case g: DynamoDBQuery.GetItem => Some(g.projections.toSet) }
        assertTrue(batchProjections == getProjections, getProjections.flatten.flatten.nonEmpty)
      },
      test("each item decodes on its own: one that doesn't decode is a Left, the others still come back") {
        val (result, _) = run(
          batchGet(customers)(List("c1", "c2").map(byId)),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem, Item("customer_id" -> "c2")))))
        )
        val (bad, good) = result.items.partitionMap(identity)
        assertTrue(good == Chunk(ada), bad.size == 1, result.outcome == Batch.BatchOutcome.Complete)
      },
      test("a key with no item has none, and the batch is still Complete") {
        val (result, _) = run(
          batchGet(customers)(List("c1", "c2").map(byId)),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem))))
        )
        assertTrue(result.items == Chunk(Right(ada)), result.outcome == Batch.BatchOutcome.Complete)
      },
      test("Incomplete hands back this table's leftover keys, with the items read") {
        val (result, _) = run(
          batchGet(customers)(List("c1", "c2").map(byId)).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), leftover(c2)))
        )
        assertTrue(result.items == Chunk(Right(ada)), result.outcome == Batch.BatchOutcome.Incomplete(Chunk(c2)))
      },
      test("Failed keeps the items read before the failure and the keys still outstanding") {
        val resubmitOnce     = RetryPolicy.ExponentialBackoff(maxRetries = 1, initialDelay = 1.millis, jitter = false)
        val (result, interp) = run(
          batchGet(customers)(List("c1", "c2").map(byId)).withBatchUnprocessedRetryPolicy(resubmitOnce),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), leftover(c2))),
          Left(boom)
        )
        assertTrue(
          sentKeys(interp) == List(Set(c1, c2), Set(c2)),
          result.items == Chunk(Right(ada)),
          result.outcome == Batch.BatchOutcome.Failed(boom, Chunk(c2), 1, 0)
        )
      },
      test("keys that don't resolve fail the batch when it runs, every one reported") {
        // A hand-written top-level codec can't be navigated, so no key path resolves against it.
        val handWritten = DdbExprApi.Table(
          "customers",
          new DynamoDBCodec[Customer] {
            def encoder: Encoder[Customer] = c => AttributeValue.String(c.id)
            def decoder: Decoder[Customer] = _ => Left(DynamoDBError.DecodingError("unused"))
          }
        )
        val q           = batchGet(handWritten)(List("c1", "c2").map(byId))
        assert(Try(DummyIOInterpreter.run(q.asInstanceOf[DynamoDBQuery[Any, Any]]).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[InvalidPath], classOf[InvalidPath]))
        )
      }
    )
  )
}
