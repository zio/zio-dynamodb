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

import zio.dynamodb.{ Batch => DynamoDBBatch, ConsistencyMode, DynamoDBQuery, Item, PrimaryKey, RetryPolicy }

import zio.blocks.chunk.Chunk

import scala.concurrent.duration.DurationInt

/**
 * `batchGetItem`/`batchWriteItem` build one batch request from a `Iterable[A]` plus a function
 * from each `A` to a single-item `getItem`/`putItem`/`deleteItem` query — there's no per-model
 * derivation involved, `A` can be anything the caller has on hand (here, a plain order ID).
 */
object Batch {

  private val table = "orders"

  private val orderIds: List[String] = List("o1", "o2")

  // Every batch below resubmits its unprocessed keys / items by default (RetryPolicy.fullJitter()).
  // .withBatchUnprocessedRetryPolicy overrides that per call; RetryPolicy.NoRetry returns Incomplete instead.
  val batchGet: DynamoDBQuery[Any, DynamoDBBatch.GetResult] =
    DynamoDBQuery
      .batchGetItem(orderIds) { id =>
        DynamoDBQuery.getItem(table, PrimaryKey("id" -> id))
      }
      .withBatchUnprocessedRetryPolicy(RetryPolicy.ExponentialBackoff(maxRetries = 3, initialDelay = 50.millis))

  // Consistency is sent per table
  val batchGetStrong: DynamoDBQuery[Any, DynamoDBBatch.GetResult] =
    DynamoDBQuery.batchGetItem(orderIds) { id =>
      DynamoDBQuery.getItem(table, PrimaryKey("id" -> id)).consistency(ConsistencyMode.Strong)
    }

  val batchWrite: DynamoDBQuery[Any, DynamoDBBatch.WriteResult] =
    DynamoDBQuery.batchWriteItem(orderIds) { id =>
      DynamoDBQuery.putItem(table, Item("id" -> id, "status" -> "pending"))
    }

  val batchDelete: DynamoDBQuery[Any, DynamoDBBatch.WriteResult] =
    DynamoDBQuery.batchWriteItem(orderIds) { id =>
      DynamoDBQuery.deleteItem(table, PrimaryKey("id" -> id))
    }

  // Put and delete mixed in one batch, decided by matching on the input's own shape.
  sealed trait OrderSync
  object OrderSync {
    final case class Upsert(id: String) extends OrderSync
    final case class Remove(id: String) extends OrderSync
  }

  private val orderSyncs: List[OrderSync] = List(OrderSync.Upsert("o1"), OrderSync.Remove("o2"))

  val batchWriteMixed: DynamoDBQuery[Any, DynamoDBBatch.WriteResult] =
    DynamoDBQuery.batchWriteItem(orderSyncs) {
      case OrderSync.Upsert(id) => DynamoDBQuery.putItem(table, Item("id" -> id, "status" -> "pending"))
      case OrderSync.Remove(id) => DynamoDBQuery.deleteItem(table, PrimaryKey("id" -> id))
    }

  // Gets from two tables in one batch, the table chosen by matching on the input's own shape.
  private val customerTable = "customers"

  sealed trait Lookup
  object Lookup {
    final case class Order(id: String)    extends Lookup
    final case class Customer(id: String) extends Lookup
  }

  private val lookups: List[Lookup] = List(Lookup.Order("o1"), Lookup.Customer("c1"), Lookup.Order("o2"))

  val batchGetMixed: DynamoDBQuery[Any, DynamoDBBatch.GetResult] =
    DynamoDBQuery.batchGetItem(lookups) {
      case Lookup.Order(id)    => DynamoDBQuery.getItem(table, PrimaryKey("id" -> id))
      case Lookup.Customer(id) => DynamoDBQuery.getItem(customerTable, PrimaryKey("id" -> id))
    }

  // Items come back grouped by table name (`items: Map[String, Chunk[Item]]`), whatever the outcome; a key with no
  // matching item is simply absent. `result.outcome` says whether any keys are left over.
  def ordersAndCustomers(result: DynamoDBBatch.GetResult): (Chunk[Item], Chunk[Item]) =
    (result.items.getOrElse(table, Chunk.empty), result.items.getOrElse(customerTable, Chunk.empty))

  // What a batch left over: unprocessed when its resubmissions ran out, or outstanding when a call failed. Outstanding
  // writes aren't confirmed either way - a timed-out request may have been applied. Sending a put or delete again
  // leaves the item as the batch meant to write it, unless something else has written that item since.
  def leftoverGets(result: DynamoDBBatch.GetResult): Map[String, DynamoDBBatch.TableGet] =
    result.outcome match {
      case DynamoDBBatch.BatchOutcome.Complete                     => Map.empty
      case DynamoDBBatch.BatchOutcome.Incomplete(unprocessed)      => unprocessed
      case DynamoDBBatch.BatchOutcome.Failed(_, outstanding, _, _) => outstanding
    }

  def leftoverWrites(result: DynamoDBBatch.WriteResult): Map[String, Chunk[DynamoDBBatch.Write]] =
    result.outcome match {
      case DynamoDBBatch.BatchOutcome.Complete                     => Map.empty
      case DynamoDBBatch.BatchOutcome.Incomplete(unprocessed)      => unprocessed
      case DynamoDBBatch.BatchOutcome.Failed(_, outstanding, _, _) => outstanding
    }

  // The next batch, built from the leftovers: each table's keys with that table's own projection and consistency.
  def resendGets(leftovers: Map[String, DynamoDBBatch.TableGet]): DynamoDBQuery[Any, DynamoDBBatch.GetResult] =
    DynamoDBQuery.batchGetItem(leftovers.toList.flatMap { case (table, get) => get.keysSet.map((table, get, _)) }) {
      case (table, get, key) =>
        DynamoDBQuery.getItem(table, key, get.projectionExpressionSet.toSeq: _*).consistency(get.consistency)
    }

  def resendWrites(leftovers: Map[String, Chunk[DynamoDBBatch.Write]]): DynamoDBQuery[Any, DynamoDBBatch.WriteResult] =
    DynamoDBQuery.batchWriteItem(leftovers.toList.flatMap { case (table, writes) => writes.map(table -> _) }) {
      case (table, DynamoDBBatch.Put(item))   => DynamoDBQuery.putItem(table, item)
      case (table, DynamoDBBatch.Delete(key)) => DynamoDBQuery.deleteItem(table, key)
    }
}
