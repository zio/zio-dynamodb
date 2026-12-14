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

package examples.highlevelapi

import examples.lowerlevelapi.{ Batch => LowLevelBatch }
import zio.blocks.chunk.Chunk
import zio.dynamodb.{ Batch, CannedItemInterpreter, Item, RetryPolicy }
import zio.test._

/**
 * Runs `BatchWrites` against canned batch responses - no network call, no Docker. Round-tripping against a real table
 * is covered in `it` (`DdbExprApiSpec`, "with a renamed key, batch puts and deletes match what get and batchGet read").
 */
object BatchWritesSpec extends ZIOSpecDefault {

  // stored with the renamed key
  private val graceStored: Batch.Write = Batch.Put(Item("customer_id" -> "c2", "name" -> "Grace"))

  def spec = suite("BatchWrites")(
    test("batch put and batch delete run to Complete") {
      val interp = new CannedItemInterpreter(
        None,
        batchWrites = List(CannedItemInterpreter.batchWriteReply(), CannedItemInterpreter.batchWriteReply())
      )
      val put    = interp.run(BatchWrites.putAll).unsafeRun()
      val delete = interp.run(BatchWrites.deleteAll).unsafeRun()
      assertTrue(put.outcome == Batch.BatchOutcome.Complete, delete.outcome == Batch.BatchOutcome.Complete)
    },
    test("a put left over comes back as the stored item, and is sent again as it is") {
      val interp = new CannedItemInterpreter(
        None,
        batchWrites = List(
          CannedItemInterpreter.batchWriteReply(Map("customers" -> Chunk(graceStored))),
          CannedItemInterpreter.batchWriteReply()
        )
      )
      val first  = interp.run(BatchWrites.putAll.withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry)).unsafeRun()
      val second = interp.run(LowLevelBatch.resendWrites(LowLevelBatch.leftoverWrites(first))).unsafeRun()
      assertTrue(
        first.outcome == Batch.BatchOutcome.Incomplete(Map("customers" -> Chunk(graceStored))),
        interp.sentBatchWrites.last == Map("customers" -> Chunk(graceStored)),
        second.outcome == Batch.BatchOutcome.Complete
      )
    }
  )
}
