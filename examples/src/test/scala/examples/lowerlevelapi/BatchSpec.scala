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

package examples.lowerlevelapi

import zio.blocks.chunk.Chunk
import zio.dynamodb.{
  Batch => DynamoDBBatch,
  CannedItemInterpreter,
  ConsistencyMode,
  DummyIOInterpreter,
  DynamoDBQuery,
  Interpreter,
  Item,
  PrimaryKey,
  RetryPolicy
}
import zio.dynamodb.ExecuteSyntax._
import zio.test._
import zio.test.Assertion._

object BatchSpec extends ZIOSpecDefault {

  private val o2      = PrimaryKey("id" -> "o2")
  private val o1Item  = Item("id" -> "o1", "status" -> "pending")
  private val o2Item  = Item("id" -> "o2", "status" -> "pending")
  private val boom    = new RuntimeException("boom")
  private val noRetry = RetryPolicy.NoRetry

  implicit val interpreter: Interpreter[zio.dynamodb.DummyIO] = DummyIOInterpreter

  def spec = suite("Batch — batchGetItem and batchWriteItem execute")(
    test("all batch queries execute") {
      val ran = for {
        _ <- Batch.batchGet.execute
        _ <- Batch.batchGetStrong.execute
        _ <- Batch.batchWrite.execute
        _ <- Batch.batchDelete.execute
        _ <- Batch.batchWriteMixed.execute
        _ <- Batch.batchGetMixed.execute
      } yield assertCompletes
      ran.unsafeRun()
    },
    test("a batch get's leftovers go into the next batch, each table with its own projection and consistency") {
      val interp      = new CannedItemInterpreter(
        None,
        batchGets = List(
          CannedItemInterpreter.batchGetReply(
            Map("orders" -> Chunk(o1Item)),
            Map("orders" -> DynamoDBBatch.TableGet(Chunk(o2), Chunk.empty))
          ),
          CannedItemInterpreter.batchGetReply(Map("orders" -> Chunk(o2Item)))
        )
      )
      val first       = interp.run(Batch.batchGetStrong.withBatchUnprocessedRetryPolicy(noRetry)).unsafeRun()
      val second      = interp.run(Batch.resendGets(Batch.leftoverGets(first))).unsafeRun()
      val readInTotal = first.items.getOrElse("orders", Chunk.empty) ++ second.items.getOrElse("orders", Chunk.empty)
      assertTrue(
        interp.sentBatchGets.last == Map(
          "orders" -> DynamoDBBatch.TableGet(Chunk(o2), Chunk.empty, ConsistencyMode.Strong)
        ),
        readInTotal == Chunk(o1Item, o2Item),
        second.outcome == DynamoDBBatch.BatchOutcome.Complete
      )
    },
    test("a batch write's unprocessed delete goes into the next batch as a delete") {
      val unprocessed = Map("orders" -> Chunk[DynamoDBBatch.Write](DynamoDBBatch.Delete(o2)))
      val interp      = new CannedItemInterpreter(
        None,
        batchWrites = List(CannedItemInterpreter.batchWriteReply(unprocessed), CannedItemInterpreter.batchWriteReply())
      )
      val first       = interp.run(Batch.batchWriteMixed.withBatchUnprocessedRetryPolicy(noRetry)).unsafeRun()
      val second      = interp.run(Batch.resendWrites(Batch.leftoverWrites(first))).unsafeRun()
      assertTrue(
        first.outcome == DynamoDBBatch.BatchOutcome.Incomplete(unprocessed),
        interp.sentBatchWrites.last == unprocessed,
        second.outcome == DynamoDBBatch.BatchOutcome.Complete
      )
    },
    test("a failed batch write's outstanding writes go into the next batch") {
      val interp =
        new CannedItemInterpreter(None, batchWrites = List(Left(boom), CannedItemInterpreter.batchWriteReply()))
      val first  = interp.run(Batch.batchWrite).unsafeRun()
      val second = interp.run(Batch.resendWrites(Batch.leftoverWrites(first))).unsafeRun()
      val puts   = Chunk[DynamoDBBatch.Write](DynamoDBBatch.Put(o1Item), DynamoDBBatch.Put(o2Item))
      assertTrue(
        first.outcome == DynamoDBBatch.BatchOutcome.Failed(boom, Map("orders" -> puts), 0, 0),
        interp.sentBatchWrites.last == Map("orders" -> puts),
        second.outcome == DynamoDBBatch.BatchOutcome.Complete
      )
    },
    // Leftovers are only useful if code outside the library can turn them back into a batch.
    test("code outside the library can name and match the leftover types, to build the next batch from them") {
      for {
        writeType <- typeCheck("(w: zio.dynamodb.Batch.Write) => w")
        matchPut  <- typeCheck(
                       """(w: zio.dynamodb.Batch.Write) => w match {
                         case zio.dynamodb.Batch.Put(item)   => zio.dynamodb.DynamoDBQuery.putItem("t", item)
                         case zio.dynamodb.Batch.Delete(key) => zio.dynamodb.DynamoDBQuery.deleteItem("t", key)
                       }"""
                     )
        tableGet  <- typeCheck("(t: zio.dynamodb.Batch.TableGet) => t.keys")
        // control: a leftover value can be used when its type is never written out
        useValue  <- typeCheck(
                       """(r: zio.dynamodb.Batch.GetResult) => r.outcome match {
                         case zio.dynamodb.Batch.BatchOutcome.Incomplete(left) => left.values.map(_.keys.size).sum
                         case _                                                => 0
                       }"""
                     )
      } yield assert(writeType)(isRight(anything)) && assert(matchPut)(isRight(anything)) &&
        assert(tableGet)(isRight(anything)) && assert(useValue)(isRight(anything))
    }
  )
}
