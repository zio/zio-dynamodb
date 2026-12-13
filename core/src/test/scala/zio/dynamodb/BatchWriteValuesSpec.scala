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
import zio.dynamodb.DynamoDBError.QueryBuilderError.UnsupportedRequestParameter
import zio.dynamodb.DynamoDBQuery.{ batchWrite, deleteItem, putItem, BatchWriteItem }
import zio.dynamodb.QueryBuilderErrorAssertions._
import zio.test._
import zio.test.Assertion._

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.duration._
import scala.util.Try

object BatchWriteValuesSpec extends ZIOSpecDefault {

  // A change to the customers or orders table, identified by the caller's own value.
  sealed trait Change                   extends Product with Serializable
  final case class Upsert(id: String)   extends Change
  final case class Remove(id: String)   extends Change
  final case class NewOrder(id: String) extends Change

  private def write(change: Change) = change match {
    case Upsert(id)   => putItem("customers", Item("id" -> id, "name" -> s"name-$id"))
    case Remove(id)   => deleteItem("customers", PrimaryKey("id" -> id))
    case NewOrder(id) => putItem("orders", Item("id" -> id))
  }

  private def written(change: Change): (String, Batch.Write) = change match {
    case Upsert(id)   => "customers" -> Batch.Put(Item("id" -> id, "name" -> s"name-$id"))
    case Remove(id)   => "customers" -> Batch.Delete(PrimaryKey("id" -> id))
    case NewOrder(id) => "orders"    -> Batch.Put(Item("id" -> id))
  }

  // DynamoDB's unprocessed writes for these changes, grouped by table as it returns them.
  private def unprocessed(changes: Change*): Map[String, Chunk[Batch.Write]] =
    changes.map(written).groupBy(_._1).map { case (table, ws) => table -> Chunk.fromIterable(ws.map(_._2)) }

  private val boom = new RuntimeException("boom")

  private def runCanned[A](
    q: DynamoDBQuery[Any, A],
    responses: Either[Throwable, BatchWriteItem.Response]*
  ): (A, CannedItemInterpreter) = {
    val interp = new CannedItemInterpreter(None, batchWrites = responses.toList)
    (interp.run(q).unsafeRun(), interp)
  }

  private def leftovers[A](result: Batch.WriteResultOf[A]): Chunk[A] = result.outcome match {
    case Batch.BatchOutcome.Incomplete(values) => values
    case _                                     => Chunk.empty
  }

  def spec = suite("batchWrite")(
    test("sends the same writes as batchWriteItem") {
      val changes      = List(Upsert("c1"), Remove("c2"), NewOrder("o1"))
      val (_, viaVals) = runCanned(batchWrite(changes)(write), CannedItemInterpreter.batchWriteReply())
      val (_, viaItem) =
        runCanned(DynamoDBQuery.batchWriteItem(changes)(write), CannedItemInterpreter.batchWriteReply())
      assertTrue(viaVals.sentBatchWrites == viaItem.sentBatchWrites, viaVals.sentBatchWrites.size == 1)
    },
    test("every write confirmed is Complete") {
      val (result, _) = runCanned(batchWrite(List(Upsert("c1")))(write), CannedItemInterpreter.batchWriteReply())
      assertTrue(result.outcome == Batch.BatchOutcome.Complete)
    },
    test("Incomplete hands back the values whose puts and deletes are left over, across tables, in input order") {
      val changes     = List(Upsert("c1"), Remove("c2"), NewOrder("o1"), Upsert("c3"))
      val (result, _) = runCanned(
        batchWrite(changes)(write).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
        CannedItemInterpreter.batchWriteReply(unprocessed(NewOrder("o1"), Remove("c2")))
      )
      assertTrue(result.outcome == Batch.BatchOutcome.Incomplete(Chunk[Change](Remove("c2"), NewOrder("o1"))))
    },
    test("leftover values go straight back into the same call") {
      val changes        = List(Upsert("c1"), Upsert("c2"))
      val (first, _)     = runCanned(
        batchWrite(changes)(write).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
        CannedItemInterpreter.batchWriteReply(unprocessed(Upsert("c2")))
      )
      val (second, sent) = runCanned(batchWrite(leftovers(first))(write), CannedItemInterpreter.batchWriteReply())
      assertTrue(
        leftovers(first) == Chunk(Upsert("c2")),
        sent.sentBatchWrites == List(Map("customers" -> Chunk(written(Upsert("c2"))._2))),
        second.outcome == Batch.BatchOutcome.Complete
      )
    },
    test("values whose writes are identical are left over together") {
      val (result, _) = runCanned(
        batchWrite(List[Change](Upsert("c1"), Upsert("c2"), Upsert("c1")))(write)
          .withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
        CannedItemInterpreter.batchWriteReply(unprocessed(Upsert("c1")))
      )
      assertTrue(result.outcome == Batch.BatchOutcome.Incomplete(Chunk[Change](Upsert("c1"), Upsert("c1"))))
    },
    test("a put with an empty set is matched when DynamoDB returns it without that attribute, as AWS sends it") {
      val tagged      = Item("id" -> "c1", "tags" -> Set.empty[String], "name" -> "Ada")
      val (result, _) = runCanned(
        batchWrite(List("c1", "c2"))(id => putItem("customers", if (id == "c1") tagged else Item("id" -> id)))
          .withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
        CannedItemInterpreter.batchWriteReply(
          Map("customers" -> Chunk[Batch.Write](Batch.Put(Item("id" -> "c1", "name" -> "Ada"))))
        )
      )
      assertTrue(result.outcome == Batch.BatchOutcome.Incomplete(Chunk("c1")))
    },
    test("the same write under another table isn't a leftover of this one") {
      // "orders" gets Put(Item("id" -> "o1")); the same item left over under "customers" wasn't sent there.
      val elsewhere   = Map("customers" -> Chunk[Batch.Write](Batch.Put(Item("id" -> "o1"))))
      val (result, _) = runCanned(
        batchWrite(List(NewOrder("o1")))(write).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
        CannedItemInterpreter.batchWriteReply(elsewhere)
      )
      assert(result.outcome)(
        isSubtype[Batch.BatchOutcome.Failed[Chunk[Change]]](
          hasField[Batch.BatchOutcome.Failed[Chunk[Change]], Throwable](
            "cause",
            _.cause,
            isSubtype[IllegalStateException](hasMessage(containsString("on 'customers'")))
          ) &&
            hasField[Batch.BatchOutcome.Failed[Chunk[Change]], Chunk[Change]]("outstanding", _.outstanding, isEmpty)
        )
      )
    },
    test("an unprocessed write that wasn't in the request makes the batch Failed, naming it, keeping what matched") {
      val foreign     = Batch.Delete(PrimaryKey("id" -> "c9"))
      val (result, _) = runCanned(
        batchWrite(List(Upsert("c1"), Upsert("c2")))(write).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry),
        CannedItemInterpreter.batchWriteReply(Map("customers" -> Chunk(written(Upsert("c2"))._2, foreign)))
      )
      assert(result.outcome)(
        isSubtype[Batch.BatchOutcome.Failed[Chunk[Change]]](
          hasField[Batch.BatchOutcome.Failed[Chunk[Change]], Throwable](
            "cause",
            _.cause,
            isSubtype[IllegalStateException](hasMessage(containsString("c9")))
          ) &&
            hasField[Batch.BatchOutcome.Failed[Chunk[Change]], Chunk[Change]](
              "outstanding",
              _.outstanding,
              equalTo(Chunk[Change](Upsert("c2")))
            ) &&
            hasField[Batch.BatchOutcome.Failed[Chunk[Change]], (Int, Int)](
              "retries",
              f => (f.unprocessedRetries, f.errorRetries),
              equalTo((0, 0))
            )
        )
      )
    },
    test("Failed hands back the values still outstanding, with the retry counts") {
      val resubmitOnce     = RetryPolicy.ExponentialBackoff(maxRetries = 1, initialDelay = 1.millis, jitter = false)
      val (result, interp) = runCanned(
        batchWrite(List(Upsert("c1"), Remove("c2")))(write).withBatchUnprocessedRetryPolicy(resubmitOnce),
        CannedItemInterpreter.batchWriteReply(unprocessed(Remove("c2"))),
        Left(boom)
      )
      assertTrue(
        interp.sentBatchWrites.size == 2,
        result.outcome == Batch.BatchOutcome.Failed(boom, Chunk[Change](Remove("c2")), 1, 0)
      )
    },
    test("a write that wasn't in the request, still outstanding when a resubmission fails, is named in the cause") {
      val foreign          = Batch.Delete(PrimaryKey("id" -> "c9"))
      val resubmitOnce     = RetryPolicy.ExponentialBackoff(maxRetries = 1, initialDelay = 1.millis, jitter = false)
      val (result, interp) = runCanned(
        batchWrite(List(Upsert("c1"), Upsert("c2")))(write).withBatchUnprocessedRetryPolicy(resubmitOnce),
        CannedItemInterpreter.batchWriteReply(Map("customers" -> Chunk(written(Upsert("c2"))._2, foreign))),
        Left(boom)
      )
      assert(interp.sentBatchWrites.size)(equalTo(2)) &&
      assert(result.outcome)(
        isSubtype[Batch.BatchOutcome.Failed[Chunk[Change]]](
          hasField[Batch.BatchOutcome.Failed[Chunk[Change]], Throwable](
            "cause",
            _.cause,
            isSubtype[IllegalStateException](hasMessage(containsString("c9")) && hasThrowableCause(equalTo(boom)))
          ) &&
            hasField[Batch.BatchOutcome.Failed[Chunk[Change]], Chunk[Change]](
              "outstanding",
              _.outstanding,
              equalTo(Chunk[Change](Upsert("c2")))
            ) &&
            hasField[Batch.BatchOutcome.Failed[Chunk[Change]], (Int, Int)](
              "retries",
              f => (f.unprocessedRetries, f.errorRetries),
              equalTo((1, 0))
            )
        )
      )
    },
    test("no values is Complete, with no call") {
      val (result, interp) = runCanned(batchWrite(List.empty[Change])(write))
      assertTrue(result.outcome == Batch.BatchOutcome.Complete, interp.requests.isEmpty)
    },
    test("a mutable input changed after building doesn't change which values come back") {
      val changes     = ArrayBuffer[Change](Upsert("c1"), Upsert("c2"))
      val q           = batchWrite(changes)(write).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry)
      changes(1) = Upsert("changed")
      val (result, _) = runCanned(q, CannedItemInterpreter.batchWriteReply(unprocessed(Upsert("c2"))))
      assertTrue(result.outcome == Batch.BatchOutcome.Incomplete(Chunk[Change](Upsert("c2"))))
    },
    test("writes that can't be sent fail the batch in F, reporting every one") {
      val q = batchWrite(List(Upsert("c1"), Upsert("c2"))) {
        case Upsert("c1") => write(Upsert("c1")).capacity(ReturnConsumedCapacity.Total)
        case other        => write(other).metrics(ReturnItemCollectionMetrics.Size)
      }
      assert(Try(new CannedItemInterpreter(None).run(q).unsafeRun()).toEither)(
        isLeft(hasProblemKinds(classOf[UnsupportedRequestParameter], classOf[UnsupportedRequestParameter]))
      )
    }
  )
}
