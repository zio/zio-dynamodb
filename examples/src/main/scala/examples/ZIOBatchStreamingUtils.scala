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

package examples

import zio._
import zio.stream.ZStream
import zio.dynamodb.{ AbstractInterpreter, Batch, DynamoDBQuery, Item, PrimaryKey, RetryPolicy }

object ZIOBatchStreamingUtils {

  private val BatchSize = 100

  /**
   * Reads items from a single DynamoDB table for a stream of primary keys using batched reads.
   * Every key is looked up in `tableName`, so the emitted items carry no table name; for a batch
   * across several tables, see `Batch.batchGetMixed` in `examples.lowerlevelapi`, where results
   * stay grouped by table.
   *
   * Keys are grouped into batches of up to 100 and run via `interp.run`, which honors the
   * AWS batch retry contract internally (see [[Batch]]). The stream never fails: incomplete
   * and failed batches are logged (ZIO logger) and skipped, and pagination continues with
   * the next batch. Unprocessed keys are resubmitted per the interpreter's
   * `defaultBatchUnprocessedRetryPolicy`; the overload taking a [[RetryPolicy]] overrides it.
   *
   * @param interp     the effect interpreter to run each batch through
   * @param tableName  the one DynamoDB table every key is read from
   * @param keys       source stream of primary keys to fetch
   */
  def batchGetItems(interp: AbstractInterpreter[Task], tableName: String)(
    keys: ZStream[Any, Nothing, PrimaryKey]
  ): ZStream[Any, Nothing, Item] =
    batchGetItemsWith(interp, tableName, identity)(keys)

  def batchGetItems(interp: AbstractInterpreter[Task], tableName: String, unprocessedRetryPolicy: RetryPolicy)(
    keys: ZStream[Any, Nothing, PrimaryKey]
  ): ZStream[Any, Nothing, Item] =
    batchGetItemsWith(interp, tableName, _.withBatchUnprocessedRetryPolicy(unprocessedRetryPolicy))(keys)

  private def batchGetItemsWith(
    interp: AbstractInterpreter[Task],
    tableName: String,
    configure: DynamoDBQuery[Any, Batch.GetResult] => DynamoDBQuery[Any, Batch.GetResult]
  )(keys: ZStream[Any, Nothing, PrimaryKey]): ZStream[Any, Nothing, Item] =
    keys
      .grouped(BatchSize)
      .mapZIO { chunk =>
        // A batch get can't hold the same key twice, and a stream of keys may repeat one: read it once.
        val query = configure(DynamoDBQuery.batchGetItem(chunk.distinct)(pk => DynamoDBQuery.GetItem(tableName, pk)))
        interp.run(query).flatMap { result =>
          // Whatever was read is in `items`, even when the batch didn't complete.
          val read = result.items.iterator.flatMap(_._2).toList
          result.outcome match {
            case Batch.BatchOutcome.Complete                                                     => ZIO.succeed(read)
            case Batch.BatchOutcome.Incomplete(unprocessed)                                      =>
              val unprocessedCount = unprocessed.values.map(_.keys.size).sum
              ZIO.logWarning(
                s"batchGetItems[$tableName]: $unprocessedCount key(s) unprocessed after policy exhaustion"
              ) *> ZIO.succeed(read)
            case Batch.BatchOutcome.Failed(cause, outstanding, unprocessedRetries, errorRetries) =>
              val outstandingCount = outstanding.values.map(_.keys.size).sum
              ZIO.logError(
                s"batchGetItems[$tableName]: batch failed with $outstandingCount key(s) outstanding " +
                  s"(unprocessedRetries=$unprocessedRetries, errorRetries=$errorRetries): ${cause.getMessage}"
              ) *> ZIO.succeed(read)
          }
        }
      }
      .orDie
      .flatMap(ZStream.fromIterable(_))
}
