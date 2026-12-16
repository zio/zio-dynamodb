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

import zio.blocks.chunk.{ Chunk, ChunkBuilder }
import zio.dynamodb.DynamoDBError.QueryBuilderError
import zio.dynamodb.Batch.{ Delete, Put, TableGet }
import zio.dynamodb.DynamoDBQuery.ZipPar
import zio.dynamodb.UpdateExpression.Action
import zio.dynamodb.Utils.ListUtils
import zio.dynamodb.proofs.{ CanFilter, CanWhere }

import scala.+:

/**
 * A description of a DynamoDB request (or a composition of several) that stays independent
 * of any effect type until it's run. `In` (contravariant) is a phantom type used to prove, at
 * compile time via [[proofs.CanWhere]]/[[proofs.CanFilter]], that a `.where`/`.filter`
 * condition attaches to a query it's actually type-compatible with; `Out` (covariant) is the
 * value the query produces once run.
 *
 * Sealed subtypes are either leaf `Constructor`s (`GetItem`, `PutItem`, `Query`, ...,
 * each shaped directly after one AWS SDK operation) or combinators (`Map`, `ZipPar`, ...)
 * built by chaining methods on an existing query. Nothing about a `DynamoDBQuery` value runs
 * anything — an interpreter (`ZioInterpreter`/`CEInterpreter`/`FutureInterpreter`, all
 * extending [[AbstractInterpreter]]) walks the ADT and issues the real AWS SDK calls.
 *
 * Methods that set a request parameter (`capacity`, `withRetryPolicy`, `indexName`, ...) apply to
 * each leg of a `zipPar`, except [[withClientRequestToken]], which fails on a whole `zipPar` because
 * a token names a single transaction. On an operation a request parameter doesn't affect, the query
 * fails when run with [[DynamoDBError.QueryBuilderError.UnsupportedRequestParameter]], naming the
 * method and where it applies - it is never silently dropped.
 */
sealed trait DynamoDBQuery[-In, +Out] { self =>

  final def map[B](f: Out => B): DynamoDBQuery[In, B] = DynamoDBQuery.Map(self, f)

  /** Runs `self` and `that` in parallel and combines their results. */
  final def zipPar[In1 <: In, B](that: DynamoDBQuery[In1, B])(implicit
    z: Zippable[Out, B]
  ): DynamoDBQuery[In1, z.Out] =
    DynamoDBQuery.ZipPar[Out, B, z.Out](self, that, z)

  final def zipParLeft[In1 <: In, B](that: DynamoDBQuery[In1, B]): DynamoDBQuery[In1, Out] =
    self.zipPar(that).map(_._1)

  final def zipParRight[In1 <: In, B](that: DynamoDBQuery[In1, B]): DynamoDBQuery[In1, B] =
    self.zipPar(that).map(_._2)

  final def zipParWith[In1 <: In, B, C](that: DynamoDBQuery[In1, B])(
    f: (Out, B) => C
  ): DynamoDBQuery[In1, C] =
    self.zipPar(that).map(f.tupled)

  /**
   * Makes a put / update / delete conditional; `CanWhere` rejects other operations at compile
   * time. A failed condition fails the effect with [[DynamoDBError.ConditionFailed]],
   * holding the existing item by default, as a write builder's `.where` does.
   */
  def where[B](conditionExpression: ConditionExpression[B])(implicit ev: CanWhere[B, Out]): DynamoDBQuery[In, Out] = {
    val _ = ev
    withConditionReturningItemOnFailure(conditionExpression)
  }

  // A write builder's `.where`: the condition plus the item-on-failure default, in a single copy.
  private[dynamodb] def withConditionReturningItemOnFailure(
    conditionExpression: ConditionExpression[_]
  ): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    =>
        ZipPar(
          left.withConditionReturningItemOnFailure(conditionExpression),
          right.withConditionReturningItemOnFailure(conditionExpression),
          zippable
        )
      case b: BuilderNode[_, _]             =>
        b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].withConditionReturningItemOnFailure(conditionExpression)
      case DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.withConditionReturningItemOnFailure(conditionExpression), mapper)
      case p: DynamoDBQuery.PutItem         =>
        p.copy(
          conditionExpression = Some(conditionExpression),
          returnValuesOnConditionCheckFailure = DynamoDBQuery.itemOnFailure
        ).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem      =>
        u.copy(
          conditionExpression = Some(conditionExpression),
          returnValuesOnConditionCheckFailure = DynamoDBQuery.itemOnFailure
        ).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem      =>
        d.copy(
          conditionExpression = Some(conditionExpression),
          returnValuesOnConditionCheckFailure = DynamoDBQuery.itemOnFailure
        ).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                => withCondition(conditionExpression)
    }

  // `where` without the CanWhere check, for builders that already know they hold a write.
  private[dynamodb] def withCondition(conditionExpression: ConditionExpression[_]): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    =>
        ZipPar(left.withCondition(conditionExpression), right.withCondition(conditionExpression), zippable)
      case b: BuilderNode[_, _]             => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].withCondition(conditionExpression)
      case DynamoDBQuery.Map(query, mapper) => DynamoDBQuery.Map(query.withCondition(conditionExpression), mapper)
      case p: DynamoDBQuery.PutItem         =>
        p.copy(conditionExpression = Some(conditionExpression)).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem      =>
        u.copy(conditionExpression = Some(conditionExpression)).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem      =>
        d.copy(conditionExpression = Some(conditionExpression)).asInstanceOf[DynamoDBQuery[In, Out]]
      // The query already failed (e.g. its key couldn't be built). A condition's problems don't depend on the
      // operation, so they are added to the error rather than dropped; other request parameters on a Fail are ignored.
      case f: DynamoDBQuery.Fail            =>
        QueryBuilderError.fromList(InvalidPaths.inCondition(conditionExpression)) match {
          case None       => self
          case Some(more) => DynamoDBQuery.Fail(() => DynamoDBError.combine(f.error(), more))
        }
      case _                                =>
        failUnsupported(
          s"'.where' has no effect on ${self.getClass.getSimpleName}; condition expressions are only " +
            s"supported on putItem/updateItem/deleteItem — did you mean '.filter'?"
        )
    }

  /**
   * Sets a query's key condition. Every `query` needs one: without it the query fails when run
   * with [[DynamoDBError.QueryBuilderError.MissingKeyCondition]].
   * {{{
   * query("students", limit = 10).whereKey($("email").partitionKey === "avi@gmail.com" && $("subject").sortKey === "maths")
   * }}}
   */
  def whereKey[From](keyConditionExpression: KeyConditionExpr[From]): DynamoDBQuery[In, Out] =
    self match {
      case DynamoDBQuery.ZipPar(left, right, zippable) =>
        DynamoDBQuery.ZipPar(left.whereKey(keyConditionExpression), right.whereKey(keyConditionExpression), zippable)
      case b: BuilderNode[_, _]                        => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].whereKey(keyConditionExpression)
      case DynamoDBQuery.Map(query, mapper)            => DynamoDBQuery.Map(query.whereKey(keyConditionExpression), mapper)

      case s: DynamoDBQuery.Query =>
        s.copy(keyConditionExpr = Some(keyConditionExpression)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                      =>
        failUnsupported(
          s"'.whereKey' has no effect on ${self.getClass.getSimpleName}; key condition expressions are " +
            s"only supported on query"
        )
    }

  private[dynamodb] final def returnValuesOnConditionCheckFailure(
    rv: ReturnValuesOnConditionCheckFailure
  ): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    =>
        ZipPar(
          left.returnValuesOnConditionCheckFailure(rv),
          right.returnValuesOnConditionCheckFailure(rv),
          zippable
        )
      case b: BuilderNode[_, _]             =>
        b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].returnValuesOnConditionCheckFailure(rv)
      case DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.returnValuesOnConditionCheckFailure(rv), mapper)
      case p: DynamoDBQuery.PutItem         =>
        p.copy(returnValuesOnConditionCheckFailure = Some(rv)).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem      =>
        u.copy(returnValuesOnConditionCheckFailure = Some(rv)).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem      =>
        d.copy(returnValuesOnConditionCheckFailure = Some(rv)).asInstanceOf[DynamoDBQuery[In, Out]]
      case c: DynamoDBQuery.ConditionCheck  =>
        c.copy(returnValuesOnConditionCheckFailure = Some(rv)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                =>
        unsupportedParameter("returnValuesOnConditionCheckFailure", "putItem/updateItem/deleteItem/conditionCheck")
    }

  /**
   * Makes a `transactWriteItems` idempotent: a repeat with the same token returns the original
   * result instead of applying the writes again. Unlike other request parameters it fails on a whole
   * `zipPar`, since a token names a single transaction - set one on each `transactWriteItems`.
   */
  final def withClientRequestToken(token: String): DynamoDBQuery[In, Out] =
    self match {
      case _: ZipPar[_, _, _]                   =>
        failUnsupported(
          "'.withClientRequestToken' has no effect on a zipPar: a token identifies a single transaction, so set " +
            "one on each transactWriteItems instead"
        )
      case b: BuilderNode[_, _]                 => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].withClientRequestToken(token)
      case DynamoDBQuery.Map(query, mapper)     => DynamoDBQuery.Map(query.withClientRequestToken(token), mapper)
      case tw: DynamoDBQuery.TransactWriteItems =>
        tw.copy(clientRequestToken = Some(token)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                    => unsupportedParameter("withClientRequestToken", "transactWriteItems")
    }

  /**
   * Retries a failed call (throttling, network errors) under `policy`, overriding the
   * interpreter's `defaultRetryPolicy`. It doesn't resubmit a batch's unprocessed keys / items -
   * see [[withBatchUnprocessedRetryPolicy]] - and items inside a transaction reject it. On an
   * `updateItem`, use it only with idempotent actions (see `DynamoDBQuery.updateItem`).
   */
  def withRetryPolicy(policy: RetryPolicy): DynamoDBQuery[In, Out] =
    self match {
      case zp @ ZipPar(left, right, zippable)     =>
        ZipPar(left.withRetryPolicy(policy), right.withRetryPolicy(policy), zippable)
      case b: BuilderNode[_, _]                   => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].withRetryPolicy(policy)
      case map @ DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.withRetryPolicy(policy), mapper)
      case bw: DynamoDBQuery.BatchWriteItem       => bw.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case bg: DynamoDBQuery.BatchGetItem         => bg.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case p: DynamoDBQuery.PutItem               => p.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem            => d.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case g: DynamoDBQuery.GetItem               => g.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem            => u.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case s: DynamoDBQuery.Scan                  => s.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case q: DynamoDBQuery.Query                 => q.copy(retryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                      =>
        unsupportedParameter(
          "withRetryPolicy",
          "getItem/putItem/updateItem/deleteItem/query/scan/batchGetItem/batchWriteItem"
        )
    }

  /**
   * Sets the retry policy governing only the resubmission of `BatchGetItem` / `BatchWriteItem`'s
   * unprocessed keys / items, independent of `.withRetryPolicy`'s effect-level retry. Overrides
   * the interpreter's `defaultBatchUnprocessedRetryPolicy`; `RetryPolicy.NoRetry` turns the
   * resubmission off for this call. Fails with `UnsupportedRequestParameter` on every other operation,
   * since only batch operations have unprocessed keys / items. See `docs/reference/retries.md`.
   */
  final def withBatchUnprocessedRetryPolicy(policy: RetryPolicy): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    =>
        ZipPar(left.withBatchUnprocessedRetryPolicy(policy), right.withBatchUnprocessedRetryPolicy(policy), zippable)
      case b: BuilderNode[_, _]             =>
        b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].withBatchUnprocessedRetryPolicy(policy)
      case DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.withBatchUnprocessedRetryPolicy(policy), mapper)
      case bw: DynamoDBQuery.BatchWriteItem =>
        bw.copy(unprocessedRetryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case bg: DynamoDBQuery.BatchGetItem   =>
        bg.copy(unprocessedRetryPolicy = Some(policy)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                => unsupportedParameter("withBatchUnprocessedRetryPolicy", "batchGetItem/batchWriteItem")
    }

  /**
   * Filter a Scan or a Query
   */
  def filter[B](filterExpression: FilterExpression[B])(implicit ev: CanFilter[B, Out]): DynamoDBQuery[In, Out] = {
    val _ = ev
    self match {
      case zp @ ZipPar(left, right, zippable)     =>
        ZipPar(
          left.filter(filterExpression.asInstanceOf[FilterExpression[zp.Left]]),
          right.filter(filterExpression.asInstanceOf[FilterExpression[zp.Right]]),
          zippable
        )
      case b: BuilderNode[_, _]                   => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].filter(filterExpression)(ev)
      case map @ DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.filter(filterExpression.asInstanceOf[FilterExpression[map.Old]]), mapper)

      case s: DynamoDBQuery.Scan  =>
        s.copy(filterExpression = Some(filterExpression)).asInstanceOf[DynamoDBQuery[In, Out]]
      case s: DynamoDBQuery.Query =>
        s.copy(filterExpression = Some(filterExpression)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                      =>
        failUnsupported(
          s"'.filter' has no effect on ${self.getClass.getSimpleName}; filter expressions are only " +
            s"supported on scan/query — did you mean '.where'?"
        )
    }
  }

  final def indexName(indexName: String): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    => ZipPar(left.indexName(indexName), right.indexName(indexName), zippable)
      case b: BuilderNode[_, _]             => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].indexName(indexName)
      case DynamoDBQuery.Map(query, mapper) => DynamoDBQuery.Map(query.indexName(indexName), mapper)
      case q: DynamoDBQuery.Scan            =>
        q.copy(indexName = Some(indexName)).asInstanceOf[DynamoDBQuery[In, Out]]
      case q: DynamoDBQuery.Query           =>
        q.copy(indexName = Some(indexName)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                => unsupportedParameter("indexName", "query/scan")
    }

  def capacity(capacity: ReturnConsumedCapacity): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)        =>
        ZipPar(left.capacity(capacity), right.capacity(capacity), zippable)
      case b: BuilderNode[_, _]                 => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].capacity(capacity)
      case DynamoDBQuery.Map(query, mapper)     =>
        DynamoDBQuery.Map(query.capacity(capacity), mapper)
      case g: DynamoDBQuery.GetItem             =>
        g.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case p: DynamoDBQuery.PutItem             =>
        p.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem          =>
        u.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem          =>
        d.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case s: DynamoDBQuery.Scan                =>
        s.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case q: DynamoDBQuery.Query               =>
        q.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case bg: DynamoDBQuery.BatchGetItem       =>
        bg.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case bw: DynamoDBQuery.BatchWriteItem     =>
        bw.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case tg: DynamoDBQuery.TransactGetItems   =>
        tg.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case tw: DynamoDBQuery.TransactWriteItems =>
        tw.copy(capacity = capacity).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                    =>
        unsupportedParameter(
          "capacity",
          "getItem/putItem/updateItem/deleteItem/query/scan/batchGetItem/batchWriteItem/transactGetItems/transactWriteItems"
        )
    }

  def consistency(consistency: ConsistencyMode): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    =>
        ZipPar(left.consistency(consistency), right.consistency(consistency), zippable)
      case b: BuilderNode[_, _]             => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].consistency(consistency)
      case DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.consistency(consistency), mapper)
      case s: DynamoDBQuery.Scan            =>
        s.copy(consistency = consistency).asInstanceOf[DynamoDBQuery[In, Out]]
      case q: DynamoDBQuery.Query           =>
        q.copy(consistency = consistency).asInstanceOf[DynamoDBQuery[In, Out]]
      // Set on a batch, it applies to every table the batch reads, in place of what its gets asked for.
      case b: DynamoDBQuery.BatchGetItem    =>
        b.copy(requestItems = b.requestItems.map { case (table, get) => table -> get.copy(consistency = consistency) })
          .asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                => unsupportedParameter("consistency", "getItem/query/scan/batchGetItem")
    }

  private[dynamodb] final def returns(returnValues: ReturnValues): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    =>
        ZipPar(left.returns(returnValues), right.returns(returnValues), zippable)
      case b: BuilderNode[_, _]             => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].returns(returnValues)
      case DynamoDBQuery.Map(query, mapper) =>
        DynamoDBQuery.Map(query.returns(returnValues), mapper)
      case p: DynamoDBQuery.PutItem         =>
        p.copy(returnValues = returnValues).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem      =>
        u.copy(returnValues = returnValues).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem      =>
        d.copy(returnValues = returnValues).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                => unsupportedParameter("returns", "putItem/updateItem/deleteItem")
    }

  def metrics(itemMetrics: ReturnItemCollectionMetrics): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)        =>
        ZipPar(left.metrics(itemMetrics), right.metrics(itemMetrics), zippable)
      case b: BuilderNode[_, _]                 => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].metrics(itemMetrics)
      case DynamoDBQuery.Map(query, mapper)     =>
        DynamoDBQuery.Map(query.metrics(itemMetrics), mapper)
      case p: DynamoDBQuery.PutItem             =>
        p.copy(itemMetrics = itemMetrics).asInstanceOf[DynamoDBQuery[In, Out]]
      case u: DynamoDBQuery.UpdateItem          =>
        u.copy(itemMetrics = itemMetrics).asInstanceOf[DynamoDBQuery[In, Out]]
      case d: DynamoDBQuery.DeleteItem          =>
        d.copy(itemMetrics = itemMetrics).asInstanceOf[DynamoDBQuery[In, Out]]
      case bw: DynamoDBQuery.BatchWriteItem     =>
        bw.copy(itemMetrics = itemMetrics).asInstanceOf[DynamoDBQuery[In, Out]]
      case tw: DynamoDBQuery.TransactWriteItems =>
        tw.copy(itemMetrics = itemMetrics).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                    => unsupportedParameter("metrics", "putItem/updateItem/deleteItem/batchWriteItem/transactWriteItems")
    }

  /** Resumes a query / scan after a previous page: pass that page's `lastEvaluatedKey` (`None` starts at the beginning). */
  def startKey(exclusiveStartKey: LastEvaluatedKey): DynamoDBQuery[In, Out] =
    self match {
      case DynamoDBQuery.ZipPar(left, right, zippable) =>
        DynamoDBQuery.ZipPar(left.startKey(exclusiveStartKey), right.startKey(exclusiveStartKey), zippable)
      case b: BuilderNode[_, _]                        => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].startKey(exclusiveStartKey)
      case DynamoDBQuery.Map(query, mapper)            => DynamoDBQuery.Map(query.startKey(exclusiveStartKey), mapper)
      case s: DynamoDBQuery.Scan                       =>
        s.copy(exclusiveStartKey = exclusiveStartKey).asInstanceOf[DynamoDBQuery[In, Out]]
      case s: DynamoDBQuery.Query                      =>
        s.copy(exclusiveStartKey = exclusiveStartKey).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                           => unsupportedParameter("startKey", "query/scan")
    }

  def sortOrder(ascending: Boolean): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    => ZipPar(left.sortOrder(ascending), right.sortOrder(ascending), zippable)
      case q: DynamoDBQuery.Query           => q.copy(ascending = ascending).asInstanceOf[DynamoDBQuery[In, Out]]
      case b: BuilderNode[_, _]             => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].sortOrder(ascending)
      case DynamoDBQuery.Map(query, mapper) => DynamoDBQuery.Map(query.sortOrder(ascending), mapper)
      case _                                => unsupportedParameter("sortOrder", "query")
    }

  /** For a parallel scan: this scan reads segment `index` (0-based) of `total`. */
  def segment(index: Int, total: Int): DynamoDBQuery[In, Out] =
    self match {
      case ZipPar(left, right, zippable)    => ZipPar(left.segment(index, total), right.segment(index, total), zippable)
      case b: BuilderNode[_, _]             => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].segment(index, total)
      case DynamoDBQuery.Map(query, mapper) => DynamoDBQuery.Map(query.segment(index, total), mapper)
      case s: DynamoDBQuery.Scan            =>
        s.copy(segment = index, totalSegments = total).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                => unsupportedParameter("segment", "scan")
    }

  /** Adds a global secondary index with provisioned throughput to a `createTable`. */
  def gsi(
    indexName: String,
    keySchema: KeySchema,
    projection: ProjectionType,
    readCapacityUnit: Long,
    writeCapacityUnit: Long
  ): DynamoDBQuery[In, Out] =

    self match {
      case DynamoDBQuery.ZipPar(left, right, zippable) =>
        DynamoDBQuery.ZipPar(
          left.gsi(indexName, keySchema, projection, readCapacityUnit, writeCapacityUnit),
          right.gsi(indexName, keySchema, projection, readCapacityUnit, writeCapacityUnit),
          zippable
        )
      case b: BuilderNode[_, _]                        =>
        b.asQuery
          .asInstanceOf[DynamoDBQuery[In, Out]]
          .gsi(indexName, keySchema, projection, readCapacityUnit, writeCapacityUnit)
      case DynamoDBQuery.Map(query, mapper)            =>
        DynamoDBQuery.Map(query.gsi(indexName, keySchema, projection, readCapacityUnit, writeCapacityUnit), mapper)
      case s: DynamoDBQuery.CreateTable                =>
        s.copy(globalSecondaryIndexes =
          s.globalSecondaryIndexes + GlobalSecondaryIndex(
            indexName,
            keySchema,
            projection,
            Some(ProvisionedThroughput(readCapacityUnit, writeCapacityUnit))
          )
        ).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                           => unsupportedParameter("gsi", "createTable")
    }

  /** Adds a global secondary index to a `createTable`; for a pay-per-request table, which takes no throughput. */
  def gsi(
    indexName: String,
    keySchema: KeySchema,
    projection: ProjectionType
  ): DynamoDBQuery[In, Out] =
    self match {
      case DynamoDBQuery.ZipPar(left, right, zippable) =>
        DynamoDBQuery.ZipPar(
          left.gsi(indexName, keySchema, projection),
          right.gsi(indexName, keySchema, projection),
          zippable
        )
      case b: BuilderNode[_, _]                        => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].gsi(indexName, keySchema, projection)
      case DynamoDBQuery.Map(query, mapper)            => DynamoDBQuery.Map(query.gsi(indexName, keySchema, projection), mapper)
      case s: DynamoDBQuery.CreateTable                =>
        s.copy(globalSecondaryIndexes =
          s.globalSecondaryIndexes + GlobalSecondaryIndex(
            indexName,
            keySchema,
            projection,
            None
          )
        ).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                           => unsupportedParameter("gsi", "createTable")
    }

  /** Adds a local secondary index to a `createTable`. */
  def lsi(
    indexName: String,
    keySchema: KeySchema,
    projection: ProjectionType = ProjectionType.All
  ): DynamoDBQuery[In, Out] =
    self match {
      case DynamoDBQuery.ZipPar(left, right, zippable) =>
        DynamoDBQuery.ZipPar(
          left.lsi(indexName, keySchema, projection),
          right.lsi(indexName, keySchema, projection),
          zippable
        )
      case b: BuilderNode[_, _]                        => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].lsi(indexName, keySchema, projection)
      case DynamoDBQuery.Map(query, mapper)            => DynamoDBQuery.Map(query.lsi(indexName, keySchema, projection), mapper)
      case s: DynamoDBQuery.CreateTable                =>
        s.copy(localSecondaryIndexes =
          s.localSecondaryIndexes + LocalSecondaryIndex(
            indexName,
            keySchema,
            projection
          )
        ).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                           => unsupportedParameter("lsi", "createTable")
    }

  def selectAllAttributes: DynamoDBQuery[In, Out]          = select(Select.AllAttributes, "selectAllAttributes")
  def selectAllProjectedAttributes: DynamoDBQuery[In, Out] =
    select(Select.AllProjectedAttributes, "selectAllProjectedAttributes")
  def selectSpecificAttributes: DynamoDBQuery[In, Out]     = select(Select.SpecificAttributes, "selectSpecificAttributes")
  def selectCount: DynamoDBQuery[In, Out]                  = select(Select.Count, "selectCount")

  private def select(select: Select, method: String): DynamoDBQuery[In, Out] =
    self match {
      case DynamoDBQuery.ZipPar(left, right, zippable) =>
        DynamoDBQuery.ZipPar(left.select(select, method), right.select(select, method), zippable)
      case b: BuilderNode[_, _]                        => b.asQuery.asInstanceOf[DynamoDBQuery[In, Out]].select(select, method)
      case DynamoDBQuery.Map(query, mapper)            => DynamoDBQuery.Map(query.select(select, method), mapper)
      case s: DynamoDBQuery.Scan                       => s.copy(select = Some(select)).asInstanceOf[DynamoDBQuery[In, Out]]
      case s: DynamoDBQuery.Query                      => s.copy(select = Some(select)).asInstanceOf[DynamoDBQuery[In, Out]]
      case _                                           => unsupportedParameter(method, "query/scan")
    }

  // A request parameter on an operation it doesn't affect fails the query when it runs instead of being dropped.
  // A Fail keeps its own error, and a Succeed sends no request for a parameter to affect.
  private def failUnsupported(message: => String): DynamoDBQuery[In, Out] =
    self match {
      case _: DynamoDBQuery.Fail | _: DynamoDBQuery.Succeed[_] => self
      case _                                                   =>
        DynamoDBQuery.fail(QueryBuilderError(new QueryBuilderError.UnsupportedRequestParameter(message)))
    }

  private def unsupportedParameter(method: String, supportedOn: String): DynamoDBQuery[In, Out] =
    failUnsupported(
      s"'.$method' has no effect on ${self.getClass.getSimpleName}; it is only supported on $supportedOn"
    )

}

/**
 * Factory methods for every Low-Level constructor (`getItem`, `putItem`, `updateItem`,
 * `deleteItem`, `query`, `scan`, `batchGetItem`, `batchWriteItem`,
 * `transactGetItems`, `transactWriteItems`, `createTable`, `deleteTable`, `describeTable`)
 * and the ADT case classes each one builds. See the "CRUD Operations" page on the project
 * docs site for the full Low-Level/High-Level/AWS-SDK operation matrix.
 */
object DynamoDBQuery {

  private[dynamodb] val itemOnFailure: Option[ReturnValuesOnConditionCheckFailure] = Some(
    ReturnValuesOnConditionCheckFailure.AllOld
  )
  import scala.collection.immutable.{ Map => ScalaMap, Set => ScalaSet }

  def succeed[A](a: => A): DynamoDBQuery[Any, A] = Succeed(() => a)

  def fail(e: => DynamoDBError): DynamoDBQuery[Any, Nothing] = Fail(() => e)

  private[dynamodb] final case class ZipPar[A, B, C](
    left: DynamoDBQuery[_, A],
    right: DynamoDBQuery[_, B],
    zippable: Zippable.Out[A, B, C]
  ) extends DynamoDBQuery[Any, C] {
    type Left  = A
    type Right = B
  }

  private[dynamodb] final case class Map[A, B](query: DynamoDBQuery[_, A], mapper: A => B)
      extends DynamoDBQuery[Any, B] {
    type Old = A
  }

  private[dynamodb] final case class Fail(error: () => DynamoDBError) extends Constructor[Any, Nothing]

  def apply[A](a: => A): DynamoDBQuery[Any, A] = Succeed(() => a)

  private[dynamodb] final case class Succeed[A](value: () => A) extends Constructor[Any, A]

  /**
   * One `BatchGetItem` with a `getItem` per value. Running it gives a [[Batch.GetResult]] -
   * partial failure is a value, not a failed effect - and resubmits unprocessed keys per the
   * interpreter's `defaultBatchUnprocessedRetryPolicy`. `body` returns a plain `getItem`, optionally with
   * `.consistency`; anything else (a mapped get, other request parameters, a High-Level `get`) doesn't compile. A
   * `GetItem` built directly with a capacity or retry policy set fails the batch when it runs, as do a key added twice
   * to one table and gets on one table with different projections (or the same in another order) or consistency. The
   * batch is sent as one request: more than 100 keys fails with an `InvalidBatch` problem before anything is sent, so
   * split larger inputs yourself.
   */
  def batchGetItem[A](values: Iterable[A])(body: A => GetItem): DynamoDBQuery[Any, Batch.GetResult] = {
    val builder = new BatchGetItem.Builder
    values.foreach(a => builder.add(body(a)))
    builder.result()
  }

  /**
   * One `BatchWriteItem` with a put or delete per value. Running it gives a [[Batch.WriteResult]]
   * and resubmits unprocessed items, as [[batchGetItem]] does for keys. Sent as one request: more than 25 writes fails
   * with an `InvalidBatch` problem before anything is sent.
   *
   * `body` can return a Low-Level `putItem` / `deleteItem` or a High-Level `put` / `deleteFrom` -
   * only plain ones: a condition, `.returning` or an update doesn't compile here. The batch itself
   * (its result and what to do with unprocessed items) stays Low-Level.
   */
  def batchWriteItem[A](values: Iterable[A])(
    body: A => WriteBuilder[_, Unit, _ <: WriteOp.Batchable]
  ): DynamoDBQuery[Any, Batch.WriteResult] =
    values.foldLeft(BatchWriteItem()) { (batch, a) =>
      batch + body(a)
    }

  sealed trait Constructor[-In, +A] extends DynamoDBQuery[In, A]

  sealed trait Write[-In, +A] extends Constructor[In, A]

  final case class GetItem(
    tableName: String,
    key: PrimaryKey,
    projections: List[ProjectionExpression[_, _]] =
      List.empty, // If no attribute names are specified, then all attributes are returned,
    consistency: ConsistencyMode = ConsistencyMode.Weak,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    retryPolicy: Option[RetryPolicy] = None
  ) extends Constructor[Any, Option[Item]] {
    // Returns GetItem rather than DynamoDBQuery, so a get with a consistency set is still accepted where a GetItem
    // is required (batchGetItem, transactGetItems).
    override def consistency(consistency: ConsistencyMode): GetItem = copy(consistency = consistency)
  }

  private[dynamodb] final case class PutItem(
    tableName: String,
    item: Item,
    conditionExpression: Option[ConditionExpression[_]] = None,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    itemMetrics: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics.None,
    returnValues: ReturnValues = ReturnValues.None, // PutItem does not recognize any values other than NONE or ALL_OLD.
    retryPolicy: Option[RetryPolicy] = None,
    returnValuesOnConditionCheckFailure: Option[ReturnValuesOnConditionCheckFailure] = None
  ) extends Write[Any, Option[Item]]

  private[dynamodb] final case class UpdateItem(
    tableName: String,
    key: PrimaryKey,
    updateExpression: UpdateExpression[_],
    conditionExpression: Option[ConditionExpression[_]] = None,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    itemMetrics: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics.None,
    returnValues: ReturnValues = ReturnValues.None,
    returnValuesOnConditionCheckFailure: Option[ReturnValuesOnConditionCheckFailure] = None,
    retryPolicy: Option[RetryPolicy] = None
  ) extends Constructor[Any, Option[Item]]

  private[dynamodb] final case class DeleteItem(
    tableName: String,
    key: PrimaryKey,
    conditionExpression: Option[ConditionExpression[_]] = None,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    itemMetrics: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics.None,
    returnValues: ReturnValues =
      ReturnValues.None, // DeleteItem does not recognize any values other than NONE or ALL_OLD.
    retryPolicy: Option[RetryPolicy] = None,
    returnValuesOnConditionCheckFailure: Option[ReturnValuesOnConditionCheckFailure] = None
  ) extends Write[Any, Option[Item]]

  private[dynamodb] final case class ConditionCheck(
    tableName: String,
    key: PrimaryKey,
    conditionExpression: ConditionExpression[_],
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    returnValuesOnConditionCheckFailure: Option[ReturnValuesOnConditionCheckFailure] = None
  ) extends Constructor[Any, Unit] {

    private[dynamodb] def withoutItemOnConditionFailure: ConditionCheck =
      copy(returnValuesOnConditionCheckFailure = Some(ReturnValuesOnConditionCheckFailure.None))
  }

  private[dynamodb] final case class TransactGetItems(
    getItems: Chunk[GetItem],
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None
  ) extends Constructor[Any, Chunk[Option[Item]]]

  private[dynamodb] final case class TransactWriteItems(
    writeItems: Chunk[DynamoDBQuery[Any, Any]],
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    itemMetrics: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics.None,
    clientRequestToken: Option[String] = None
  ) extends Constructor[Any, Unit]

  private[dynamodb] final case class Scan(
    tableName: String,
    limit: Int,
    indexName: Option[String] = None,
    consistency: ConsistencyMode = ConsistencyMode.Weak,
    exclusiveStartKey: LastEvaluatedKey =
      None,                                                     // allows client to control start position - eg for client managed paging
    filterExpression: Option[FilterExpression[_]] = None,
    projections: List[ProjectionExpression[_, _]] = List.empty, // if empty all attributes will be returned
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    select: Option[Select] = None,                              // if ProjectExpression supplied then only valid value is SpecificAttributes
    segment: Int = 0,
    totalSegments: Int = 1,
    retryPolicy: Option[RetryPolicy] = None
  ) extends Constructor[Any, Page[Item]]

  private[dynamodb] final case class Query(
    tableName: String,
    limit: Int,
    indexName: Option[String] = None,
    consistency: ConsistencyMode = ConsistencyMode.Weak,
    exclusiveStartKey: LastEvaluatedKey =
      None,                                                     // allows client to control start position - eg for client managed paging
    filterExpression: Option[FilterExpression[_]] = None,
    keyConditionExpr: Option[KeyConditionExpr[_]] = None,
    projections: List[ProjectionExpression[_, _]] = List.empty, // if empty all attributes will be returned
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    select: Option[Select] = None,                              // if ProjectExpression supplied then only valid value is SpecificAttributes
    ascending: Boolean = true,
    retryPolicy: Option[RetryPolicy] = None
  ) extends Constructor[Any, Page[Item]]

  private[dynamodb] final case class CreateTable(
    tableName: String,
    keySchema: KeySchema,
    attributeDefinitions: NonEmptySet[AttributeDefinition],
    billingMode: BillingMode,
    globalSecondaryIndexes: Set[GlobalSecondaryIndex] = Set.empty,
    localSecondaryIndexes: Set[LocalSecondaryIndex] = Set.empty,
    sseSpecification: Option[SSESpecification] = None,
    tags: ScalaMap[String, String] = ScalaMap.empty // you can have up to 50 tags
  ) extends Constructor[Any, Unit]
  private[dynamodb] final case class DeleteTable(
    tableName: String
  ) extends Constructor[Any, Unit]
  private[dynamodb] final case class DescribeTable(
    tableName: String
  ) extends Constructor[Any, DescribeTableResponse]
  // TODO: (adam) Add more fields here, this was for some basic testing initially
  final case class DescribeTableResponse(
    tableArn: String,
    tableStatus: TableStatus,
    tableSizeBytes: Long,
    itemCount: Long
  ) {
    override def toString: String =
      s"tableArn: $tableArn, tableStatus: $tableStatus, tableSizeBytes: $tableSizeBytes, itemCount: $itemCount"
  }
  sealed trait TableStatus
  object TableStatus {
    case object Creating                          extends TableStatus
    case object Updating                          extends TableStatus
    case object Deleting                          extends TableStatus
    case object Active                            extends TableStatus
    case object InaccessibleEncryptionCredentials extends TableStatus
    case object Archiving                         extends TableStatus
    case object Archived                          extends TableStatus
    case object ReplicationNotAuthorized          extends TableStatus
    case object unknownToSdkVersion               extends TableStatus
  }

  private[dynamodb] final case class BatchGetItem(
    requestItems: ScalaMap[String, Batch.TableGet] = ScalaMap.empty,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    private[dynamodb] val orderedGetItems: Chunk[GetItem] =
      Chunk.empty, // track order of added GetItems for later unpacking
    retryPolicy: Option[RetryPolicy] = None,
    // Governs only the batch unprocessed retry — independent of
    // `retryPolicy`, which governs the effect-level loop. See `.withBatchUnprocessedRetryPolicy`.
    unprocessedRetryPolicy: Option[RetryPolicy] = None,
    // The item problems found while building, combined; the batch fails with them when run.
    itemError: Option[DynamoDBError] = None,
    // Each table's keys so far, only to spot a key added twice while building: `keys` keeps every key as added.
    private[dynamodb] val keyIndex: ScalaMap[String, ScalaSet[PrimaryKey]] = ScalaMap.empty,
    // The (table, key) pairs already reported as repeated, so a key added three times is one problem.
    private[dynamodb] val repeatedKeys: ScalaSet[(String, PrimaryKey)] = ScalaSet.empty
  ) extends Constructor[Any, Batch.GetResult] { self =>

    private[dynamodb] def withItemError(error: Option[DynamoDBError]): BatchGetItem =
      error match {
        case None    => self
        case Some(e) => copy(itemError = Some(itemError.fold(e)(DynamoDBError.combine(_, e))))
      }

    def +(getItem: GetItem): BatchGetItem = {
      val tableName = getItem.tableName
      val key       = getItem.key
      val existing  = self.requestItems.get(tableName)
      // A batch from the Builder (or a copy of one) has no index yet: start from the table's keys.
      val seen      = self.keyIndex.getOrElse(tableName, existing.fold(ScalaSet.empty[PrimaryKey])(_.keys.toSet))
      val withKey   = seen + key
      val repeated  = withKey eq seen // an immutable Set returns itself when the key is already in it
      val tableGet  = existing match {
        case None    => Batch.TableGet(Chunk.single(key), BatchGetItem.projectionsOf(getItem), getItem.consistency)
        case Some(t) => t.copy(keys = t.keys :+ key)
      }
      val added     = self
        .copy(
          requestItems = self.requestItems.updated(tableName, tableGet),
          orderedGetItems = self.orderedGetItems :+ getItem,
          keyIndex = if (repeated) self.keyIndex else self.keyIndex.updated(tableName, withKey)
        )
        .withItemError(BatchGetItem.unsupportedItemSetting(getItem))
        .withItemError(BatchGetItem.consistencyConflict(existing, getItem))
        .withItemError(BatchGetItem.projectionConflict(existing, getItem))
      if (repeated) added.withRepeatedKey(tableName, key) else added
    }

    private def withRepeatedKey(tableName: String, key: PrimaryKey): BatchGetItem =
      if (repeatedKeys.contains((tableName, key))) self
      else
        copy(repeatedKeys = repeatedKeys + ((tableName, key)))
          .withItemError(Some(BatchGetItem.repeatedKey(tableName, key)))

    def addAll(entries: GetItem*): BatchGetItem =
      entries.foldLeft(self) { case (batch, getItem) =>
        batch + getItem
      }
  }
  private[dynamodb] object BatchGetItem {
    // A batch get sends each item's key, and per table its projections and consistency; capacity and
    // retry policy belong on the batch.
    // Every unsupported setting is reported, one problem each.
    private[dynamodb] def unsupportedItemSetting(g: GetItem): Option[DynamoDBError] =
      unsupported(
        (if (g.retryPolicy.isDefined) "withRetryPolicy" :: Nil else Nil) :::
          (if (g.capacity != ReturnConsumedCapacity.None) "capacity" :: Nil else Nil)
      )

    private def unsupported(parameters: List[String]): Option[DynamoDBError] =
      QueryBuilderError.fromList(
        parameters.map(p =>
          new QueryBuilderError.UnsupportedRequestParameter(
            s"'.$p' has no effect on an item inside batchGetItem; set it on the batch"
          )
        )
      )

    private[dynamodb] def consistencyConflict(existing: Option[TableGet], g: GetItem): Option[DynamoDBError] =
      existing.flatMap(t => consistencyConflict(t.consistency, g))

    // AWS takes one ConsistentRead per table, so gets on one table must agree on it.
    private def consistencyConflict(tableConsistency: ConsistencyMode, g: GetItem): Option[DynamoDBError] =
      if (tableConsistency == g.consistency) None
      else
        Some(
          QueryBuilderError(
            new QueryBuilderError.UnbatchableQuery(
              s"gets on table '${g.tableName}' ask for different consistency; batchGetItem sends one " +
                "ConsistentRead per table"
            )
          )
        )

    private[dynamodb] def projectionsOf(g: GetItem): Chunk[ProjectionExpression[_, _]] =
      if (g.projections.isEmpty) Chunk.empty else Chunk.fromIterable(g.projections)

    private[dynamodb] def projectionConflict(existing: Option[TableGet], g: GetItem): Option[DynamoDBError] =
      existing.flatMap(t => projectionConflict(t.projections, g))

    // AWS takes one ProjectionExpression per table: the first get's projections are what's sent, and only those are
    // checked for invalid paths when the batch runs. A get asking for others fails the batch, and since its other
    // projections are never sent, their invalid paths are reported here, with the conflict.
    private def projectionConflict(tableProjections: Chunk[ProjectionExpression[_, _]], g: GetItem) =
      if (sameProjections(tableProjections, g.projections)) None
      else {
        val notSent = g.projections.filterNot(tableProjections.contains)
        Some(
          QueryBuilderError(
            ::(
              new QueryBuilderError.UnbatchableQuery(
                s"gets on table '${g.tableName}' ask for different projections; batchGetItem sends one " +
                  "ProjectionExpression per table"
              ),
              InvalidPaths(g.copy(projections = notSent))
            )
          )
        )
      }

    private def sameProjections(sent: Chunk[ProjectionExpression[_, _]], asked: List[ProjectionExpression[_, _]]) =
      if (sent.isEmpty) asked.isEmpty else sent.iterator.sameElements(asked)

    private[dynamodb] def repeatedKey(tableName: String, key: PrimaryKey): DynamoDBError =
      QueryBuilderError(
        new QueryBuilderError.UnbatchableQuery(
          s"key $key appears more than once on table '$tableName'; a batch get can't hold the same key twice"
        )
      )

    /**
     * Builds a `BatchGetItem` from many gets with mutable state, then freezes it once: `+` copies the node, its table
     * and its key index on every get. Reports the same problems, in the same order, as adding the gets with `+`.
     */
    private[dynamodb] final class Builder {
      private final class Table(first: GetItem) {
        val keys: ChunkBuilder[PrimaryKey]                 = ChunkBuilder.make[PrimaryKey]()
        val seen: java.util.HashSet[PrimaryKey]            = new java.util.HashSet[PrimaryKey]()
        var reported: java.util.HashSet[PrimaryKey]        = null // repeated keys already reported, rarely needed
        val projections: Chunk[ProjectionExpression[_, _]] = projectionsOf(first)
        val consistency: ConsistencyMode                   = first.consistency
      }

      private val tables                           = new java.util.HashMap[String, Table]()
      private val gets                             = ChunkBuilder.make[GetItem]()
      private var itemError: Option[DynamoDBError] = None

      def addError(error: Option[DynamoDBError]): Unit =
        error match {
          case None    => ()
          case Some(e) => itemError = Some(itemError.fold(e)(DynamoDBError.combine(_, e)))
        }

      def add(g: GetItem): Unit = {
        addError(unsupportedItemSetting(g))
        var table = tables.get(g.tableName)
        if (table eq null) {
          table = new Table(g)
          tables.put(g.tableName, table)
        } else {
          addError(consistencyConflict(table.consistency, g))
          addError(projectionConflict(table.projections, g))
        }
        table.keys.addOne(g.key)
        if (!table.seen.add(g.key)) {
          if (table.reported eq null) table.reported = new java.util.HashSet[PrimaryKey]()
          if (table.reported.add(g.key)) addError(Some(repeatedKey(g.tableName, g.key)))
        }
        gets.addOne(g)
      }

      def result(): BatchGetItem = {
        val requestItems = ScalaMap.newBuilder[String, TableGet]
        val it           = tables.entrySet().iterator()
        while (it.hasNext) {
          val entry = it.next()
          val t     = entry.getValue
          requestItems += entry.getKey -> TableGet(t.keys.result(), t.projections, t.consistency)
        }
        BatchGetItem(requestItems = requestItems.result(), orderedGetItems = gets.result(), itemError = itemError)
      }
    }

    final case class Response(
      // Note - if a requested item does not exist, it is not returned in the result
      responses: ScalaMap[String, Chunk[Item]] = ScalaMap.empty,
      unprocessedKeys: ScalaMap[String, TableGet] = ScalaMap.empty
    )
  }

  private[dynamodb] final case class BatchWriteItem(
    requestItems: ScalaMap[String, Chunk[Batch.Write]] = ScalaMap.empty,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    itemMetrics: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics.None,
    addList: Chunk[Batch.Write] = Chunk.empty,
    retryPolicy: Option[RetryPolicy] = None,
    // Governs only the batch unprocessed retry — independent of
    // `retryPolicy`, which governs the effect-level loop. See `.withBatchUnprocessedRetryPolicy`.
    unprocessedRetryPolicy: Option[RetryPolicy] = None,
    // The item problems found while building, combined; the batch fails with them when run.
    itemError: Option[DynamoDBError] = None
  ) extends Constructor[Any, Batch.WriteResult] { self =>
    private def withItemError(error: Option[DynamoDBError]): BatchWriteItem =
      error match {
        case None    => self
        case Some(e) => copy(itemError = Some(itemError.fold(e)(DynamoDBError.combine(_, e))))
      }

    // Only a plain put / delete builder is accepted (no condition, no ReturnValues - a batch supports
    // neither), Low-Level or High-Level. Those hold a PutItem / DeleteItem node - or, for a
    // High-Level one, a Fail when the value didn't encode or the key didn't resolve, which is kept
    // as the batch's item error and fails it when run. `In` is a phantom here, hence the cast.
    def +(writeItem: WriteBuilder[_, Unit, _ <: WriteOp.Batchable]): BatchWriteItem =
      add(writeItem.write.asInstanceOf[DynamoDBQuery[Any, Option[Item]]])

    def addAll(entries: WriteBuilder[_, Unit, _ <: WriteOp.Batchable]*): BatchWriteItem =
      entries.foldLeft(self)(_ + _)

    private def add(writeItem: DynamoDBQuery[Any, Option[Item]]): BatchWriteItem =
      writeItem match {
        case f: Fail                                         =>
          self.withItemError(Some(f.error()))
        case putItem @ PutItem(_, _, _, _, _, _, _, _)       =>
          val write = Put(putItem.item)
          self
            .copy(
              requestItems = self.requestItems
                .updated(putItem.tableName, self.requestItems.getOrElse(putItem.tableName, Chunk.empty) :+ write),
              addList = self.addList :+ write
            )
            .withItemError(
              BatchWriteItem.unsupportedItemSetting(putItem.retryPolicy, putItem.capacity, putItem.itemMetrics)
            )
        case deleteItem @ DeleteItem(_, _, _, _, _, _, _, _) =>
          val write = Delete(deleteItem.key)
          self
            .copy(
              requestItems = self.requestItems
                .updated(deleteItem.tableName, self.requestItems.getOrElse(deleteItem.tableName, Chunk.empty) :+ write),
              addList = self.addList :+ write
            )
            .withItemError(
              BatchWriteItem.unsupportedItemSetting(deleteItem.retryPolicy, deleteItem.capacity, deleteItem.itemMetrics)
            )
        case other                                           =>
          self.withItemError(
            Some(
              QueryBuilderError(
                new QueryBuilderError.UnbatchableQuery(
                  s"batchWriteItem's callback must return a put or delete, got ${other.getClass.getSimpleName}"
                )
              )
            )
          )
      }

  }

  private[dynamodb] object BatchWriteItem {
    // A batch write sends only each item (put) or key (delete); capacity, metrics and retry policy
    // belong on the batch.
    private[dynamodb] def unsupportedItemSetting(
      retryPolicy: Option[RetryPolicy],
      capacity: ReturnConsumedCapacity,
      itemMetrics: ReturnItemCollectionMetrics
    ): Option[DynamoDBError] =
      unsupported(
        (if (retryPolicy.isDefined) "withRetryPolicy" :: Nil else Nil) :::
          (if (capacity != ReturnConsumedCapacity.None) "capacity" :: Nil else Nil) :::
          (if (itemMetrics != ReturnItemCollectionMetrics.None) "metrics" :: Nil else Nil)
      )

    private def unsupported(parameters: List[String]): Option[DynamoDBError] =
      QueryBuilderError.fromList(
        parameters.map(p =>
          new QueryBuilderError.UnsupportedRequestParameter(
            s"'.$p' has no effect on an item inside batchWriteItem; set it on the batch"
          )
        )
      )

    final case class Response(
      unprocessedItems: Option[ScalaMap[String, Chunk[Batch.Write]]]
    )

  }

  def putItem(tableName: String, item: Item): ItemWriteBuilder[Any, Unit, WriteOp.Put] =
    new ItemWriteBuilder(PutItem(tableName, item), WriteBuilder.discard)

  /**
   * Never retries automatically, unlike every other operation — `action` may be a delta
   * (`.add`/`.increment`/`.decrement`/`.appendList`/`.prependList`), and retrying one after an
   * ambiguous-outcome failure can double-apply it. Attach a policy explicitly via
   * `.withRetryPolicy(...)` only when `action` is idempotent (`.set`/`.remove`/`.deleteFromSet`).
   */
  def updateItem[A](tableName: String, key: PrimaryKey)(action: Action[A]): ItemWriteBuilder[A, Unit, WriteOp.Update] =
    new ItemWriteBuilder(UpdateItem(tableName, key, UpdateExpression(action)), WriteBuilder.discard)

  /** @see the other `updateItem` overload — same retry caveat applies to `updateExpression`. */
  def updateItem(
    tableName: String,
    key: PrimaryKey,
    updateExpression: UpdateExpression[_]
  ): ItemWriteBuilder[Any, Unit, WriteOp.Update] =
    new ItemWriteBuilder(UpdateItem(tableName, key, updateExpression), WriteBuilder.discard)

  /** `None` when there is no item with that key. `projections` limit the attributes returned. */
  def getItem(
    tableName: String,
    key: PrimaryKey,
    projections: ProjectionExpression[_, _]*
  ): GetItem =
    GetItem(tableName, key, projections.toList)

  def deleteItem(tableName: String, key: PrimaryKey): ItemWriteBuilder[Any, Unit, WriteOp.Delete] =
    new ItemWriteBuilder(DeleteItem(tableName, key), WriteBuilder.discard)

  /** Sends `CreateTable` only; it doesn't wait for the table to become active. */
  def createTable(
    tableName: String,
    keySchema: KeySchema,
    attributeDefinition: AttributeDefinition,
    attributeDefinitions: AttributeDefinition*
  )(
    billingMode: BillingMode,
    globalSecondaryIndexes: Set[GlobalSecondaryIndex] = Set.empty,
    localSecondaryIndexes: Set[LocalSecondaryIndex] = Set.empty,
    sseSpecification: Option[SSESpecification] = None,
    tags: ScalaMap[String, String] = ScalaMap.empty
  ): DynamoDBQuery[Any, Unit] =
    CreateTable(
      tableName,
      keySchema,
      NonEmptySet(attributeDefinition, attributeDefinitions: _*), // do not expose NonEmptySet publicly
      billingMode,
      globalSecondaryIndexes,
      localSecondaryIndexes,
      sseSpecification,
      tags
    )

  def deleteTable(tableName: String): DynamoDBQuery[Any, Unit] =
    DeleteTable(tableName)

  def describeTable(tableName: String): DynamoDBQuery[Any, DescribeTableResponse] =
    DescribeTable(tableName)

  /**
   * One page of results: `limit` is DynamoDB's `Limit` (items evaluated, before any `.filter`).
   * Read further pages with `.startKey(page.lastEvaluatedKey)`. Needs `.whereKey`.
   */
  def query(
    tableName: String,
    limit: Int,
    indexName: Option[String] = None,
    consistency: ConsistencyMode = ConsistencyMode.Weak,
    exclusiveStartKey: LastEvaluatedKey = None,
    ascending: Boolean = true
  ): DynamoDBQuery[Any, Page[Item]] =
    Query(tableName, limit, indexName, consistency, exclusiveStartKey, ascending = ascending)

  /** One page of results, read and continued like [[query]]'s. */
  def scan(
    tableName: String,
    limit: Int,
    indexName: Option[String] = None,
    consistency: ConsistencyMode = ConsistencyMode.Weak,
    exclusiveStartKey: LastEvaluatedKey = None,
    filterExpression: Option[FilterExpression[_]] = None,
    projections: List[ProjectionExpression[_, _]] = List.empty,
    capacity: ReturnConsumedCapacity = ReturnConsumedCapacity.None,
    select: Option[Select] = None
  ): DynamoDBQuery[Any, Page[Item]] =
    Scan(
      tableName,
      limit,
      indexName,
      consistency,
      exclusiveStartKey,
      filterExpression,
      projections,
      capacity,
      select
    )

  /** Reads atomically; one `Option` per get, in the order given (`None` where there is no item). */
  def transactGetItems(items: GetItem*): DynamoDBQuery[Any, Chunk[Option[Item]]] =
    TransactGetItems(Chunk.fromIterable(items))

  // Wildcard on In too (not fixed to Any) so a High-Level put/update/deleteFrom/conditionCheck
  // value (DynamoDBQuery[SomeModel, _]) is accepted alongside Low-Level constructors. In is a
  // phantom type in this ADT — nothing at runtime reads it — so widening the declared bound
  // doesn't admit anything unsound; runAny unwraps each item to its real Write/ConditionCheck
  // leaf regardless of what In each one carries.
  /**
   * Writes atomically: every item succeeds, or DynamoDB cancels the transaction and the effect
   * fails with [[DynamoDBError.TransactionCancelled]], one reason per item. An invalid transaction
   * (not 1 to 100 items, an item it can't hold, a write with `.returning`) fails with a
   * [[DynamoDBError.QueryBuilderError]] before it is sent.
   * Takes Low-Level and High-Level puts, updates, deletes and `conditionCheck`s. zio-dynamodb
   * doesn't retry transactions; see `.withClientRequestToken` for making a retry safe.
   */
  def transactWriteItems(items: DynamoDBQuery[_, _]*): DynamoDBQuery[Any, Unit] =
    TransactWriteItems(Chunk.fromIterable(items.map(_.asInstanceOf[DynamoDBQuery[Any, Any]])))

  def conditionCheck(
    tableName: String,
    primaryKey: PrimaryKey
  )(conditionExpression: ConditionExpression[_]): ConditionCheckBuilder[Any] =
    new ConditionCheckBuilder(
      ConditionCheck(
        tableName,
        primaryKey,
        conditionExpression,
        returnValuesOnConditionCheckFailure = Some(ReturnValuesOnConditionCheckFailure.AllOld)
      )
    )

}

// -- Builders ------------------------------------------------------------
// Builders are themselves DynamoDBQuery cases, so they run and compose without a conversion. Each
// has an equivalent plain query (`asQuery`) that DynamoDBQuery's request-parameter methods delegate to when
// a builder is reached through one (e.g. nested in zipPar) and doesn't override the method itself.
sealed abstract class BuilderNode[In, Out] extends DynamoDBQuery[In, Out] {
  private[dynamodb] def asQuery: DynamoDBQuery[In, Out]
}

// A write builder: `write` is the put / update / delete node and `finish` maps its raw result, so it
// runs exactly like `Map(write, finish)` without allocating one. The concrete builders (Low-Level here
// in core, High-Level in blocks-schema-ddbexpr) extend WriteBuilder / ConditionalWriteBuilder; nothing here
// depends on them.
sealed abstract class WriteNode[In, Out] private[dynamodb] (
  private[dynamodb] val write: DynamoDBQuery[In, Option[Item]],
  private[dynamodb] val finish: Option[Item] => Out
) extends BuilderNode[In, Out] {
  private[dynamodb] def asQuery: DynamoDBQuery[In, Out] = DynamoDBQuery.Map(write, finish)
}

/**
 * A query or scan that gives `Out` when run: `read` fetches one page of raw items and `finish` turns it into `Out`,
 * e.g. a page of decoded models. Itself a [[DynamoDBQuery]], so it runs and composes directly; the concrete builders
 * override the request-parameter methods that apply to them to keep their own type.
 */
abstract class ReadBuilder[In, Out] private[dynamodb] (
  private[dynamodb] val read: DynamoDBQuery[In, Page[Item]],
  private[dynamodb] val finish: Page[Item] => Out
) extends BuilderNode[In, Out] {
  private[dynamodb] def asQuery: DynamoDBQuery[In, Out] = DynamoDBQuery.Map(read, finish)

  def execute[F[_]](implicit interpreter: Interpreter[F]): F[Out] =
    interpreter.run(this)
}

/**
 * A put / update / delete; running it gives `Out` - `Unit` unless the concrete builder's `.returning`
 * asks for the item DynamoDB sends back. `.where` makes it a
 * [[ConditionalWriteBuilder]]. Itself a [[DynamoDBQuery]], so it runs, composes (`zipPar`,
 * `transactWriteItems`) and takes the general request-parameter methods directly; the concrete builders override
 * `capacity` / `metrics` / `withRetryPolicy` to keep the builder, so they compose with `.where` /
 * `.returning` in any order.
 */
abstract class WriteBuilder[In, Out, Op <: WriteOp] private[dynamodb] (
  write0: DynamoDBQuery[In, Option[Item]],
  finish0: Option[Item] => Out
) extends WriteNode[In, Out](write0, finish0) {

  /**
   * Makes the write conditional. A failed condition fails the effect with
   * [[DynamoDBError.ConditionFailed]], whose `item` holds the item as it was -
   * AWS's `ReturnValuesOnConditionCheckFailure=ALL_OLD` is sent by default (no read capacity is consumed;
   * only the failure response is larger). Turn it off with
   * [[ConditionalWriteBuilder.withoutItemOnConditionFailure]].
   */
  def where(ce: ConditionExpression[In]): ConditionalWriteBuilder[In, Out]

  def execute[F[_]](implicit interpreter: Interpreter[F]): F[Out] =
    interpreter.run(this)
}

private[dynamodb] object WriteBuilder {
  val discard: Option[Item] => Unit = _ => ()

  def conditional[In](
    write: DynamoDBQuery[In, Option[Item]],
    ce: ConditionExpression[_]
  ): DynamoDBQuery[In, Option[Item]] =
    write.withConditionReturningItemOnFailure(ce)

  def withoutItemOnConditionFailure[In](write: DynamoDBQuery[In, Option[Item]]): DynamoDBQuery[In, Option[Item]] =
    write.returnValuesOnConditionCheckFailure(ReturnValuesOnConditionCheckFailure.None)
}

/**
 * A write with a condition. A failed condition fails the effect with
 * [[DynamoDBError.ConditionFailed]], whose `item` is the item as it was (returned by
 * default - see [[withoutItemOnConditionFailure]]); every other failure is the underlying AWS SDK
 * exception.
 */
abstract class ConditionalWriteBuilder[In, Out] private[dynamodb] (
  write0: DynamoDBQuery[In, Option[Item]],
  finish0: Option[Item] => Out
) extends WriteNode[In, Out](write0, finish0) {

  /** Replaces the condition. */
  def where(ce: ConditionExpression[In]): ConditionalWriteBuilder[In, Out]

  /**
   * Stops a failed condition from returning the existing item (`ConditionFailed.item` is then
   * `None`): for very large items or frequently failing conditions, where the larger failure
   * response isn't wanted.
   */
  def withoutItemOnConditionFailure: ConditionalWriteBuilder[In, Out]

  def execute[F[_]](implicit interpreter: Interpreter[F]): F[Out] =
    interpreter.run(this)
}

/**
 * Returned by `conditionCheck` (Low-Level and High-Level): a condition-only transaction action. A
 * failed check returns the item as it was on its `CancellationReason` by default;
 * `.withoutItemOnConditionFailure` turns that off. The general request-parameter methods keep the builder, so the
 * opt-out is available in any order.
 */
final class ConditionCheckBuilder[In] private[dynamodb] (private[dynamodb] val check: DynamoDBQuery[In, Unit])
    extends BuilderNode[In, Unit] {
  private[dynamodb] def asQuery: DynamoDBQuery[In, Unit] = check

  /** For very large items or frequently failing checks, where the item isn't wanted on failure. */
  def withoutItemOnConditionFailure: ConditionCheckBuilder[In] =
    new ConditionCheckBuilder(check match {
      case c: DynamoDBQuery.ConditionCheck => c.withoutItemOnConditionFailure
      case other                           => other // e.g. a High-Level key that didn't resolve
    })

  override def capacity(capacity: ReturnConsumedCapacity): ConditionCheckBuilder[In]        =
    new ConditionCheckBuilder(check.capacity(capacity))
  override def metrics(itemMetrics: ReturnItemCollectionMetrics): ConditionCheckBuilder[In] =
    new ConditionCheckBuilder(check.metrics(itemMetrics))
  override def withRetryPolicy(policy: RetryPolicy): ConditionCheckBuilder[In]              =
    new ConditionCheckBuilder(check.withRetryPolicy(policy))
}
