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
import zio.dynamodb.DynamoDBError.QueryBuilderError.{ InvalidBatch, InvalidPath, UnbatchableQuery }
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
    "customers" -> Batch.TableGet(Chunk.fromIterable(keys), Chunk.empty)
  )

  private def runCanned[A](
    q: DynamoDBQuery[_, A],
    responses: Either[Throwable, BatchGetItem.Response]*
  ): (A, CannedItemInterpreter) = {
    val interp = new CannedItemInterpreter(None, responses.toList)
    (interp.run(q.asInstanceOf[DynamoDBQuery[Any, A]]).unsafeRun(), interp)
  }

  private implicit class SentKeys(interp: CannedItemInterpreter) {
    // The customers keys of each batch get sent, in order.
    def sentKeys: List[Chunk[zio.dynamodb.PrimaryKey]] =
      interp.requests.collect { case b: BatchGetItem =>
        b.requestItems.get("customers").fold(Chunk.empty[zio.dynamodb.PrimaryKey])(_.keys)
      }
  }

  def spec = suite("batch gets with the High-Level API")(
    test("a High-Level get doesn't compile in batchGetItem: the batch returns raw items, not decoded ones") {
      for {
        inBatch     <-
          typeCheck("DynamoDBQuery.batchGetItem(List(\"c1\"))(id => get(customers)(Customer.id.partitionKey === id))")
        // control: the get compiles on its own, so the callback type is what rejects it
        getOnItsOwn <- typeCheck("get(customers)(Customer.id.partitionKey === \"c1\")")
      } yield assert(inBatch)(isLeft(containsString("GetItem"))) && assertTrue(getOnItsOwn.isRight)
    },
    suite("batchGet")(
      test("keys resolve through the table's codec, including the renamed key, and are sent in the values' order") {
        val (_, interp) = runCanned(batchGet(customers)(List("c1", "c2"))(byId), Right(BatchGetItem.Response()))
        assertTrue(interp.sentKeys == List(Chunk(c1, c2)))
      },
      test("a consistency set on the result is sent for the table") {
        val (_, interp) = runCanned(
          batchGet(customers)(List("c1"))(byId).consistency(ConsistencyMode.Strong),
          Right(BatchGetItem.Response())
        )
        assertTrue(
          interp.sentBatchGets.map(_.get("customers").map(_.consistency)) == List(Some(ConsistencyMode.Strong))
        )
      },
      test("it asks for the same projection as a High-Level get") {
        val (_, batchInterp) = runCanned(batchGet(customers)(List("c1"))(byId), Right(BatchGetItem.Response()))
        val (_, getInterp)   = runCanned(get(customers)(byId("c1")))
        val batchProjections = batchInterp.requests.collect { case b: BatchGetItem =>
          b.requestItems.get("customers").map(_.projections)
        }
        val getProjections   = getInterp.requests.collect { case g: DynamoDBQuery.GetItem =>
          Some(Chunk.fromIterable(g.projections))
        }
        assertTrue(batchProjections == getProjections, getProjections.flatten.flatten.nonEmpty)
      },
      test("each item decodes on its own: one that doesn't decode is a Left, the others still come back") {
        val (result, _) = runCanned(
          batchGet(customers)(List("c1", "c2"))(byId),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem, Item("customer_id" -> "c2")))))
        )
        val (bad, good) = result.items.partitionMap(identity)
        assertTrue(good == Chunk(ada), bad.size == 1, result.outcome == Batch.BatchOutcome.Complete)
      },
      test("a key with no item has none, and the batch is still Complete") {
        val (result, _) = runCanned(
          batchGet(customers)(List("c1", "c2"))(byId),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem))))
        )
        assertTrue(result.items == Chunk(Right(ada)), result.outcome == Batch.BatchOutcome.Complete)
      },
      test("Incomplete hands back the values whose keys are left over, with the items read") {
        val (result, _) = runCanned(
          batchGet(customers)(List("c1", "c2"))(byId).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), leftover(c2)))
        )
        assertTrue(result.items == Chunk(Right(ada)), result.outcome == Batch.BatchOutcome.Incomplete(Chunk("c2")))
      },
      test("leftover values go straight back into the same call") {
        val unprocessedOnce = Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), leftover(c2)))
        val (first, _)      =
          runCanned(
            batchGet(customers)(List("c1", "c2"))(byId).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
            unprocessedOnce
          )
        val idsLeft         = first.outcome match {
          case Batch.BatchOutcome.Incomplete(values) => values
          case _                                     => Chunk.empty[String]
        }
        val (_, interp)     = runCanned(batchGet(customers)(idsLeft)(byId), Right(BatchGetItem.Response()))
        assertTrue(idsLeft == Chunk("c2"), interp.sentKeys == List(Chunk(c2)))
      },
      test("values sharing a key fail the batch, one UnbatchableQuery per repeated key, naming the stored key") {
        val q = batchGet(customers)(List("c1", "c2", "c1", "c2", "c1"))(byId)
        assert(Try(DummyIOInterpreter.run(q.asInstanceOf[DynamoDBQuery[Any, Any]]).unsafeRun()).toEither)(
          isLeft(
            hasProblemKinds(classOf[UnbatchableQuery], classOf[UnbatchableQuery]) &&
              hasProblem[UnbatchableQuery](hasField("message", _.message, containsString("customer_id")))
          )
        )
      },
      test("more than 100 keys fail the batch with InvalidBatch before anything is sent") {
        val q = batchGet(customers)((1 to 101).map(i => s"c$i"))(byId)
        assert(Try(DummyIOInterpreter.run(q.asInstanceOf[DynamoDBQuery[Any, Any]]).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[InvalidBatch]))
        )
      },
      test("an unprocessed key that wasn't in the request makes the batch Failed, naming it, keeping what's known") {
        val foreign     = zio.dynamodb.PrimaryKey("customer_id" -> "c9")
        val (result, _) = runCanned(
          batchGet(customers)(List("c1", "c2"))(byId).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), leftover(c2, foreign)))
        )
        assert(result.outcome)(
          isSubtype[Batch.BatchOutcome.Failed[Chunk[String]]](
            hasField[Batch.BatchOutcome.Failed[Chunk[String]], Throwable](
              "cause",
              _.cause,
              isSubtype[IllegalStateException](hasMessage(containsString("c9")))
            ) &&
              hasField[Batch.BatchOutcome.Failed[Chunk[String]], Chunk[String]](
                "outstanding",
                _.outstanding,
                equalTo(Chunk("c2"))
              )
          )
        ) && assertTrue(result.items == Chunk(Right(ada)))
      },
      test("an unprocessed key under another table makes the batch Failed too, rather than an empty Incomplete") {
        val elsewhere   = Map("orders" -> Batch.TableGet(Chunk(zio.dynamodb.PrimaryKey("id" -> "o1")), Chunk.empty))
        val (result, _) = runCanned(
          batchGet(customers)(List("c1", "c2"))(byId).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), elsewhere))
        )
        assert(result.outcome)(
          isSubtype[Batch.BatchOutcome.Failed[Chunk[String]]](
            hasField[Batch.BatchOutcome.Failed[Chunk[String]], Throwable](
              "cause",
              _.cause,
              isSubtype[IllegalStateException](hasMessage(containsString("on 'orders'")))
            )
          )
        ) && assertTrue(result.items == Chunk(Right(ada)))
      },
      test("Failed keeps the items read before the failure and the values still outstanding") {
        val resubmitOnce     = RetryPolicy.ExponentialBackoff(maxRetries = 1, initialDelay = 1.millis, jitter = false)
        val (result, interp) = runCanned(
          batchGet(customers)(List("c1", "c2"))(byId).withBatchUnprocessedRetryPolicy(resubmitOnce),
          Right(BatchGetItem.Response(Map("customers" -> Chunk(adaItem)), leftover(c2))),
          Left(boom)
        )
        assertTrue(
          interp.sentKeys == List(Chunk(c1, c2), Chunk(c2)),
          result.items == Chunk(Right(ada)),
          result.outcome == Batch.BatchOutcome.Failed(boom, Chunk("c2"), 1, 0)
        )
      },
      test("a key the table's codec can't resolve is an InvalidPath; every such key is reported") {
        // A hand-written top-level codec can't be navigated, so neither key's path resolves: two InvalidPath problems.
        val handWritten = DdbExprApi.Table(
          "customers",
          new DynamoDBCodec[Customer] {
            def encoder: Encoder[Customer] = c => AttributeValue.String(c.id)
            def decoder: Decoder[Customer] = _ => Left(DynamoDBError.DecodingError("unused"))
          }
        )
        val q           = batchGet(handWritten)(List("c1", "c2"))(byId)
        assert(Try(DummyIOInterpreter.run(q.asInstanceOf[DynamoDBQuery[Any, Any]]).unsafeRun()).toEither)(
          isLeft(hasProblemKinds(classOf[InvalidPath], classOf[InvalidPath]))
        )
      }
    )
  )
}
