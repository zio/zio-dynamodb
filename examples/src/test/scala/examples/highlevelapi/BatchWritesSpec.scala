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

import examples.highlevelapi.BatchWrites.Customer
import zio.blocks.chunk.Chunk
import zio.dynamodb.{ Batch, CannedItemInterpreter, Item, PrimaryKey, RetryPolicy }
import zio.test._

/**
 * Runs `BatchWrites` against canned batch responses - no network call, no Docker. Round-tripping against a real table
 * is covered in `it` (`DdbExprApiSpec`, "batchWrite puts and deletes through a renamed key").
 */
object BatchWritesSpec extends ZIOSpecDefault {

  private val grace = Customer("c2", "Grace")

  def spec = suite("BatchWrites - sending the leftover customers and ids again")(
    test("a put left over comes back as the customer, and goes into the same call") {
      val interp = new CannedItemInterpreter(
        None,
        batchWrites = List(
          // stored with the renamed key
          CannedItemInterpreter.batchWriteReply(
            Map("customers" -> Chunk(Batch.Put(Item("customer_id" -> "c2", "name" -> "Grace"))))
          ),
          CannedItemInterpreter.batchWriteReply()
        )
      )
      val first  = interp
        .run(BatchWrites.putCustomers(BatchWrites.customers).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry))
        .unsafeRun()
      val second = interp.run(BatchWrites.putCustomers(BatchWrites.leftOver(first))).unsafeRun()
      assertTrue(
        BatchWrites.leftOver(first) == Chunk(grace),
        interp.sentBatchWrites.last == Map(
          "customers" -> Chunk[Batch.Write](Batch.Put(Item("customer_id" -> "c2", "name" -> "Grace")))
        ),
        second.outcome == Batch.BatchOutcome.Complete
      )
    },
    test("a delete left over comes back as the id") {
      val interp = new CannedItemInterpreter(
        None,
        batchWrites = List(
          CannedItemInterpreter.batchWriteReply(
            Map("customers" -> Chunk(Batch.Delete(PrimaryKey("customer_id" -> "c1"))))
          )
        )
      )
      val result = interp
        .run(BatchWrites.deleteCustomers(List("c1", "c2")).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry))
        .unsafeRun()
      assertTrue(BatchWrites.leftOver(result) == Chunk("c1"))
    }
  )
}
