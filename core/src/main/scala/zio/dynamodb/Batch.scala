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
import zio.dynamodb.DynamoDBError.DecodingError

/**
 * Result types for batch execution with built-in retry.
 *
 * Batch queries run through the same [[AbstractInterpreter.run]] entry point as every other
 * [[DynamoDBQuery]] — build one with [[DynamoDBQuery.batchWriteItem]] or
 * [[DynamoDBQuery.batchGetItem]] and call `interpreter.run(query)`. The interpreter honors the
 * AWS batch retry contract internally — resubmitting unprocessed keys/items — so the caller
 * never has to implement that loop themselves.
 *
 * Two independent retry loops, each with its own policy:
 * - Effect-level: a failed request (throttling, network) is retried per `.withRetryPolicy`,
 *   else the interpreter's `defaultRetryPolicy` (off by default).
 * - Batch unprocessed retry: unprocessed keys/items are re-submitted until all are processed
 *   or the policy is exhausted, per `.withBatchUnprocessedRetryPolicy`, else the
 *   interpreter's `defaultBatchUnprocessedRetryPolicy` (on by default, with
 *   [[RetryPolicy.fullJitter]]). With neither, the batch runs once.
 *
 * A result holds what came back, plus a [[Batch.BatchOutcome]] saying how the batch ended. Non-fatal
 * effect errors (e.g. throttling, SDK validation failures) are captured in [[Batch.BatchOutcome.Failed]]
 * rather than raising a failed effect. Fatal errors (e.g. `OutOfMemoryError`, which the effect runtime
 * treats as a defect) bypass this wrapping and propagate as a failed `F` — the caller must not attempt
 * to recover from them as ordinary batch failures.
 */
object Batch {

  /** The keys still to read from one table in a batch get, with that table's projection and consistency. */
  final case class TableGet(
    keysSet: Set[PrimaryKey],
    projectionExpressionSet: Set[ProjectionExpression[_, _]],
    consistency: ConsistencyMode = ConsistencyMode.Weak
  )

  /** One write still to apply in a batch write: `putItem(table, item)` or `deleteItem(table, key)` sends it again. */
  sealed trait Write
  final case class Put(item: Item)         extends Write
  final case class Delete(key: PrimaryKey) extends Write

  sealed trait BatchOutcome[+Leftovers]
  object BatchOutcome {

    /** Every key read, or every write applied; nothing left over. */
    case object Complete extends BatchOutcome[Nothing]

    /** The calls succeeded, but DynamoDB kept returning leftovers until the unprocessed-retry setting ran out. */
    final case class Incomplete[+Leftovers](unprocessed: Leftovers) extends BatchOutcome[Leftovers]

    /**
     * A call failed (throttling, network) after its retries were used up. `outstanding` is what had not been
     * confirmed when it failed: a write in it may still have been applied. `unprocessedRetries` is the number of
     * resubmissions of leftovers before the failure (0 = failed on the first submission), `errorRetries` the
     * retries after errors within the submission that failed (0 = failed on its first attempt).
     */
    final case class Failed[+Leftovers](
      cause: Throwable,
      outstanding: Leftovers,
      unprocessedRetries: Int,
      errorRetries: Int
    ) extends BatchOutcome[Leftovers]
  }

  /**
   * The result of running a [[DynamoDBQuery.batchGetItem]]: the items read, per table, and how the batch ended, with
   * per-table leftovers that keep their projection and consistency. A key with no item in the table has no entry in
   * `items`.
   */
  final case class GetResult(
    items: Map[String, Chunk[Item]],
    outcome: BatchOutcome[Map[String, TableGet]]
  )

  /**
   * The result of running a [[DynamoDBQuery.batchWriteItem]], of Low-Level or High-Level items: a write returns
   * nothing, so it holds only how the batch ended.
   */
  final case class WriteResult(outcome: BatchOutcome[Map[String, Chunk[Write]]])

  /**
   * The result of running a High-Level `batchGet` on one table: each item decoded on its own, so one that doesn't
   * decode is a `Left` rather than a failed batch, and how the batch ended, with the leftovers as the caller's own
   * values (`K`), so they can be passed straight back to the same call. Items come back in no particular order; a key
   * with no item in the table has none.
   */
  final case class DecodedGetResult[+K, +A](
    items: Chunk[Either[DecodingError, A]],
    outcome: BatchOutcome[Chunk[K]]
  )

  private[dynamodb] val CompleteWrite: WriteResult  = WriteResult(BatchOutcome.Complete)
  private[dynamodb] val CompleteEmptyGet: GetResult = GetResult(Map.empty, BatchOutcome.Complete)
}
