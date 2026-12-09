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

import examples.highlevelapi.BatchWrites.{ customerTable, Customer }
import zio.blocks.chunk.Chunk
import zio.dynamodb.{ Batch, DynamoDBError, DynamoDBQuery }
import zio.dynamodb.blocks.schema.ddbexpr.dsl._

/**
 * `batchGet` reads several models from one table in one call: each key goes through the table's codec (so the renamed
 * `customer_id` key matches), and each item is decoded on its own, so one that doesn't decode is a `Left` rather than a
 * failed batch. Whatever is left over comes back as your own ids, ready for the same call again.
 */
object BatchGets {

  def getCustomers(ids: Iterable[String]): DynamoDBQuery[Customer, Batch.DecodedGetResult[String, Customer]] =
    batchGet(customerTable)(ids)(id => Customer.id.partitionKey === id) // max 100 per batch

  final case class Read(
    customers: Chunk[Customer],
    undecodable: Chunk[DynamoDBError.DecodingError],
    idsLeft: Chunk[String]
  )

  def summarise(result: Batch.DecodedGetResult[String, Customer]): Read = {
    val (undecodable, customers) = result.items.partitionMap(identity)
    val idsLeft                  = result.outcome match {
      case Batch.BatchOutcome.Complete                     => Chunk.empty[String]
      case Batch.BatchOutcome.Incomplete(unprocessed)      => unprocessed // pass to getCustomers again
      case Batch.BatchOutcome.Failed(_, outstanding, _, _) => outstanding
    }
    Read(customers, undecodable, idsLeft)
  }
}
