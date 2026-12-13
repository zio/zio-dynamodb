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

  /**
   * The result of running a [[DynamoDBQuery.batchWrite]]: how the batch ended, with the leftovers as the caller's own
   * values, so they can be passed straight back to the same call.
   */
  final case class WriteResultOf[+A](outcome: BatchOutcome[Chunk[A]])

  private[dynamodb] val CompleteWrite: WriteResult              = WriteResult(BatchOutcome.Complete)
  private[dynamodb] val CompleteEmptyGet: GetResult             = GetResult(Map.empty, BatchOutcome.Complete)
  private[dynamodb] val CompleteWriteOf: WriteResultOf[Nothing] = WriteResultOf(BatchOutcome.Complete)

  // The table of each value in a batchWrite, by position. A batch on one table keeps just that name.
  private[dynamodb] sealed trait ValueTables {
    def apply(i: Int): String
  }
  private[dynamodb] object ValueTables       {
    final case class One(table: String)                extends ValueTables {
      def apply(i: Int): String = table
    }
    final case class ByPosition(tables: Chunk[String]) extends ValueTables {
      def apply(i: Int): String = tables(i)
    }
    val NoValues: ValueTables = ByPosition(Chunk.empty)
  }

  // `values`, the tables and `writes` line up by position: the result is only mapped when every write built, so each
  // value added exactly one write.
  private[dynamodb] def writeResultOf[A](
    values: Iterable[A],
    tables: ValueTables,
    writes: Chunk[Write]
  ): WriteResult => WriteResultOf[A] = { result =>
    result.outcome match {
      case BatchOutcome.Complete                                                     => CompleteWriteOf
      case BatchOutcome.Incomplete(unprocessed)                                      =>
        val sent       = writes.map(asSent)
        val left       = valuesFor(unprocessed, values, tables, sent)
        // Every unprocessed write should be one this batch sent, under the table it was sent to. One that isn't means
        // the response can't be trusted, so the batch is Failed, with a cause naming the writes. An Incomplete result
        // doesn't record how many times leftovers were resubmitted, so both retry counts are 0 here.
        val unexpected = unexpectedWrites(unprocessed, tables, sent)
        if (unexpected.isEmpty) WriteResultOf(BatchOutcome.Incomplete(left))
        else WriteResultOf(BatchOutcome.Failed(unexpectedWritesError(unexpected, null), left, 0, 0))
      case BatchOutcome.Failed(cause, outstanding, unprocessedRetries, errorRetries) =>
        // After a resubmission, outstanding is what DynamoDB last returned as unprocessed, so it is checked the same
        // way. Writes the batch didn't send make the cause an exception naming them, with the call's own error as its
        // cause, as on the Incomplete path.
        val sent       = writes.map(asSent)
        val left       = valuesFor(outstanding, values, tables, sent)
        val unexpected = unexpectedWrites(outstanding, tables, sent)
        val reported   = if (unexpected.isEmpty) cause else unexpectedWritesError(unexpected, cause)
        WriteResultOf(BatchOutcome.Failed(reported, left, unprocessedRetries, errorRetries))
    }
  }

  // The values whose write, under its table, is among `leftovers`, in the order of `values`.
  //
  // `leftovers` is DynamoDB's answer: writes grouped by table, in no particular order. It's only ever asked "is this
  // write here?", never iterated for order, so neither the map's order nor the order within a table matters. The
  // order comes from walking `values`, and `tables(i)` and `writes(i)` are that value's table and write (they line up
  // by position, see `writeResultOf`).
  //
  // A write is matched with its table, so the same item put to two tables is two different leftovers. Two values with
  // the same write to the same table both match, so both come back: DynamoDB can't say which of them it skipped.
  private def valuesFor[A](
    leftovers: Map[String, Chunk[Write]],
    values: Iterable[A],
    tables: ValueTables,
    writes: Chunk[Write]
  ): Chunk[A] = {
    val leftoversByTable = leftovers.map { case (table, ws) =>
      table -> ws.map(asSent).toSet
    } // only for membership checks
    val out              = zio.blocks.chunk.ChunkBuilder.make[A]()
    val it               = values.iterator
    var i                = 0 // position of `value` in `values`, `tables` and `writes`
    while (it.hasNext) {
      val value = it.next()
      if (leftoversByTable.get(tables(i)).exists(_.contains(writes(i)))) out.addOne(value)
      i += 1
    }
    out.result()
  }

  // The leftover writes this batch didn't send under that table.
  private def unexpectedWrites(
    leftovers: Map[String, Chunk[Write]],
    tables: ValueTables,
    writes: Chunk[Write]
  ): List[(String, Write)] = {
    val sent = writes.iterator.zipWithIndex.map { case (w, i) => (tables(i), w) }.toSet
    leftovers.toList.flatMap { case (table, ws) =>
      ws.toList.collect { case w if !sent((table, asSent(w))) => table -> w }
    }
  }

  // DynamoDB rejects an empty set, so the AWS encoder leaves one out (a List or Map keeps its other elements), and a put
  // comes back as unprocessed without it. Writes are compared in that form; an item with no empty set is returned as is.
  private def asSent(write: Write): Write = write match {
    case Put(item) if item.map.valuesIterator.exists(hasEmptySet) =>
      Put(AttrMap(item.map.flatMap { case (name, av) => withoutEmptySets(av).map(name -> _) }))
    case other                                                    => other
  }

  private def isEmptySet(av: AttributeValue): Boolean = av match {
    case AttributeValue.StringSet(v) => v.isEmpty
    case AttributeValue.NumberSet(v) => v.isEmpty
    case b: AttributeValue.BinarySet => b.value.isEmpty
    case _                           => false
  }

  private def hasEmptySet(av: AttributeValue): Boolean = av match {
    case AttributeValue.List(v) => v.exists(hasEmptySet)
    case AttributeValue.Map(v)  => v.valuesIterator.exists(hasEmptySet)
    case other                  => isEmptySet(other)
  }

  private def withoutEmptySets(av: AttributeValue): Option[AttributeValue] = av match {
    case _ if isEmptySet(av)    => None
    case AttributeValue.List(v) => Some(AttributeValue.List(Chunk.fromIterable(v.flatMap(withoutEmptySets))))
    case AttributeValue.Map(v)  => Some(AttributeValue.Map(v.flatMap { case (k, x) => withoutEmptySets(x).map(k -> _) }))
    case other                  => Some(other)
  }

  // `cause` is the failed call's own error, or null when no call failed.
  private def unexpectedWritesError(writes: List[(String, Write)], cause: Throwable): IllegalStateException =
    new IllegalStateException(
      "batchWrite: DynamoDB returned unprocessed writes that weren't in the request: " +
        s"${writes.map { case (table, write) => s"$write on '$table'" }.mkString(", ")}. This is a bug in zio-dynamodb " +
        "or an unexpected DynamoDB response.",
      cause
    )
}
