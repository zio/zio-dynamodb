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
 * Runs `BatchGets` against canned batch responses - no network call, no Docker. Round-tripping against a real table is
 * covered in `it` (`DdbExprApiSpec`, "batchGet reads and decodes several items in one call").
 */
object BatchGetsSpec extends ZIOSpecDefault {

  def spec = suite("BatchGets - decoding each item, and sending the leftover ids again")(
    test("items that decode, items that don't, and the ids left over; the leftovers go into the same call") {
      val interp = new CannedItemInterpreter(
        None,
        batchGets = List(
          CannedItemInterpreter.batchGetReply(
            // stored with the renamed key; the second item has no name, so it doesn't decode
            Map("customers" -> Chunk(Item("customer_id" -> "c1", "name" -> "Ada"), Item("customer_id" -> "c2"))),
            Map("customers" -> Batch.TableGet(Chunk(PrimaryKey("customer_id" -> "c3")), Chunk.empty))
          ),
          CannedItemInterpreter.batchGetReply(Map("customers" -> Chunk(Item("customer_id" -> "c3", "name" -> "Grace"))))
        )
      )
      val first  = BatchGets.summarise(
        interp
          .run(BatchGets.getCustomers(List("c1", "c2", "c3")).withBatchUnprocessedRetryPolicy(RetryPolicy.NoRetry))
          .unsafeRun()
      )
      val second = BatchGets.summarise(interp.run(BatchGets.getCustomers(first.idsLeft)).unsafeRun())
      assertTrue(
        first.customers == Chunk(Customer("c1", "Ada")),
        first.undecodable.size == 1,
        first.idsLeft == Chunk("c3"),
        interp.sentBatchGets.last.get("customers").map(_.keys).contains(Chunk(PrimaryKey("customer_id" -> "c3"))),
        second.customers == Chunk(Customer("c3", "Grace")),
        second.idsLeft.isEmpty
      )
    }
  )
}
