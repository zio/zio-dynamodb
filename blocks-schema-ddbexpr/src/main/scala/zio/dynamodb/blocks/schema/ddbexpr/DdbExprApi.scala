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

package zio.dynamodb.blocks.schema.ddbexpr

import zio.blocks.chunk.Chunk
import zio.blocks.schema.SchemaExpr
import zio.dynamodb._
import zio.dynamodb.blocks.schema.DynamoDBCodec
import zio.dynamodb.proofs.CanFilter

import scala.annotation.implicitNotFound

private[ddbexpr] final case class CodecEntry[A](codec: DynamoDBCodec[A], projections: Chunk[ProjectionExpression[_, _]])

// Shared helper for the builders below: interpret a DdbExpr / SchemaExpr condition with the
// originating table's deriver configuration, so `.filter` / `.where` resolve the same
// attribute names and encode literals the same way as the item body. Kept top-level (not
// on DdbExprApiSyntax, which is mixed into more than one object) so there is a single
// canonical helper regardless of which facade the call site imported.
private[ddbexpr] object BuilderSupport {
  def decode[From](table: Table[From], item: Item): Either[DynamoDBError.DecodingError, From] =
    table.decode(item)

  // `values` and `gets` line up by position: the result is only decoded when every key resolved, so each value added
  // exactly one get.
  def decodeBatch[K, From](
    table: Table[From],
    values: Iterable[K],
    gets: Chunk[DynamoDBQuery.GetItem]
  ): Batch.GetResult => Batch.DecodedGetResult[K, From] = { result =>
    def leftovers(tableGet: Option[Batch.TableGet]): (Chunk[K], Set[PrimaryKey]) =
      tableGet.fold((Chunk.empty[K], Set.empty[PrimaryKey]))(t => valuesFor(t.keys, values, gets))
    val outcome                                                                  = result.outcome match {
      case Batch.BatchOutcome.Complete                                                     => Batch.BatchOutcome.Complete
      case Batch.BatchOutcome.Incomplete(unprocessed)                                      =>
        val (left, unmatched) = leftovers(unprocessed.get(table.name))
        // Every unprocessed key should be one this batch sent, on this batch's one table. One that isn't - including
        // any key under another table - means the response can't be trusted, so the batch is Failed, with a cause
        // naming the keys; there were no failed calls, so no retries to count.
        val unexpected        = unmatched.map(table.name -> _) ++
          (unprocessed - table.name).flatMap { case (otherTable, get) => get.keys.map(otherTable -> _) }
        if (unexpected.isEmpty) Batch.BatchOutcome.Incomplete(left)
        else Batch.BatchOutcome.Failed(unexpectedKeys(table.name, unexpected), left, 0, 0)
      case Batch.BatchOutcome.Failed(cause, outstanding, unprocessedRetries, errorRetries) =>
        // Outstanding is what this batch sent, so every key matches a value.
        Batch.BatchOutcome.Failed(cause, leftovers(outstanding.get(table.name))._1, unprocessedRetries, errorRetries)
    }
    Batch.DecodedGetResult(result.items.getOrElse(table.name, Chunk.empty).map(decode(table, _)), outcome)
  }

  // The value of each leftover key, in the values' order - a batch can't hold a key twice, so each key has one value -
  // and any leftover key that no value has.
  private def valuesFor[K](
    leftovers: Chunk[PrimaryKey],
    values: Iterable[K],
    gets: Chunk[DynamoDBQuery.GetItem]
  ): (Chunk[K], Set[PrimaryKey]) = {
    val keys = leftovers.toSet
    (
      Chunk.fromIterator(
        values.iterator.zip(gets.iterator).collect { case (value, get) if keys.contains(get.key) => value }
      ),
      keys -- gets.iterator.map(_.key)
    )
  }

  private def unexpectedKeys(tableName: String, keys: Iterable[(String, PrimaryKey)]): IllegalStateException =
    new IllegalStateException(
      s"batchGet on '$tableName': DynamoDB returned unprocessed keys that weren't in the request: " +
        s"${keys.map { case (table, key) => s"$key on '$table'" }.mkString(", ")}. This is a bug in zio-dynamodb or " +
        "an unexpected DynamoDB response."
    )

  def decodeReturned[From](
    table: Table[From]
  ): Option[Item] => Option[Either[DynamoDBError.DecodingError, From]] =
    _.map(decode(table, _))

  def decodePage[From](table: Table[From]): Page[Item] => Page[Either[DynamoDBError.DecodingError, From]] =
    page => Page(page.items.map(decode(table, _)), page.lastEvaluatedKey, page.count, page.scannedCount)

  // A read builder filters its raw page of items. The filter's type parameter is only a compile-time check, already
  // made against the model by the builder's own `filter`, so the condition attaches as an item filter.
  def filterPage(read: DynamoDBQuery[Any, Page[Item]], filter: FilterExpression[_]): DynamoDBQuery[Any, Page[Item]] =
    read.filter[Item](filter.asInstanceOf[FilterExpression[Item]])

  // A key that can't be built fails the whole query, so the rest of the operation's problems are added to its
  // error; one run then reports them all.
  def keyFailed(
    error: DynamoDBError.QueryBuilderError,
    more: List[DynamoDBError.QueryBuilderError.Problem]
  ): DynamoDBQuery[Any, Nothing] =
    DynamoDBQuery.fail(DynamoDBError.QueryBuilderError.fromList(more).fold(error)(error ++ _))

  def condition[From](expr: DdbExpr[From, Boolean], table: Table[From]): ConditionExpression[From] =
    DdbExprInterpreter
      .toConditionExpression(expr, table.exprCtx)
      .fold(ConditionExpression.Failure(_), identity)
}

/**
 * A scan of one page of a [[Table]]; running it gives a `Page` of decoded items, each a `Left` if it doesn't decode.
 * `.filter` resolves attribute names and encodes values with the table's codec, so it matches what `put` writes. Every
 * request parameter that applies to a scan keeps the builder, so a chain stays table-aware in any order.
 */
final class ScanBuilder[From] private[ddbexpr] (
  private[ddbexpr] val table: Table[From],
  private val scan: DynamoDBQuery[Any, Page[Item]]
) extends ReadBuilder[From, Page[Either[DynamoDBError.DecodingError, From]]](scan, table.decodePage) {
  private def next(scan: DynamoDBQuery[Any, Page[Item]]): ScanBuilder[From] = new ScanBuilder(table, scan)

  def filter(expr: DdbExpr[From, Boolean]): ScanBuilder[From]  = filter(BuilderSupport.condition(expr, table))
  def filter(se: SchemaExpr[From, Boolean]): ScanBuilder[From] = filter(DdbExpr.Builtin(se))
  // A Low-Level condition such as `$("name") === "x"`: more specific than the inherited `filter[B]`, so it's chosen
  // without searching for `CanFilter`, which can't pin `B` for a condition on `Any`.
  def filter(ce: ConditionExpression[From]): ScanBuilder[From] = next(BuilderSupport.filterPage(scan, ce))
  override def filter[B](filterExpression: FilterExpression[B])(implicit
    ev: CanFilter[B, Page[Either[DynamoDBError.DecodingError, From]]]
  ): ScanBuilder[From]                                         = next(BuilderSupport.filterPage(scan, filterExpression))

  override def startKey(exclusiveStartKey: LastEvaluatedKey): ScanBuilder[From] = next(scan.startKey(exclusiveStartKey))
  override def capacity(capacity: ReturnConsumedCapacity): ScanBuilder[From]    = next(scan.capacity(capacity))
  override def consistency(consistency: ConsistencyMode): ScanBuilder[From]     = next(scan.consistency(consistency))
  override def indexName(indexName: String): ScanBuilder[From]                  = next(scan.indexName(indexName))
  override def withRetryPolicy(policy: RetryPolicy): ScanBuilder[From]          = next(scan.withRetryPolicy(policy))
  override def segment(index: Int, total: Int): ScanBuilder[From]               = next(scan.segment(index, total))
  override def selectAllAttributes: ScanBuilder[From]                           = next(scan.selectAllAttributes)
  override def selectAllProjectedAttributes: ScanBuilder[From]                  = next(scan.selectAllProjectedAttributes)
  override def selectSpecificAttributes: ScanBuilder[From]                      = next(scan.selectSpecificAttributes)
  override def selectCount: ScanBuilder[From]                                   = next(scan.selectCount)
}

/**
 * A query of one page of a [[Table]]; running it gives a `Page` of decoded items, each a `Left` if it doesn't decode.
 * `.whereKey` and `.filter` resolve attribute names and encode values with the table's codec. Every request parameter
 * that applies to a query keeps the builder, so a chain stays table-aware in any order.
 */
final class QueryBuilder[From] private[ddbexpr] (
  private[ddbexpr] val table: Table[From],
  private val query: DynamoDBQuery[Any, Page[Item]]
) extends ReadBuilder[From, Page[Either[DynamoDBError.DecodingError, From]]](query, table.decodePage) {
  private def next(query: DynamoDBQuery[Any, Page[Item]]): QueryBuilder[From] = new QueryBuilder(table, query)

  /** Sets the key condition every `query` needs; see [[DdbExprApiSyntax.query]]. */
  def whereKey(expr: DdbKeyExpr[From]): QueryBuilder[From] =
    next(
      query.whereKey(
        DdbKeyExprInterpreter.toKeyConditionExpr(expr, table.exprCtx).fold(KeyConditionExpr.Failure(_), identity)
      )
    )

  def filter(expr: DdbExpr[From, Boolean]): QueryBuilder[From]  = filter(BuilderSupport.condition(expr, table))
  def filter(se: SchemaExpr[From, Boolean]): QueryBuilder[From] = filter(DdbExpr.Builtin(se))
  // A Low-Level condition: more specific than the inherited `filter[B]`; see ScanBuilder.
  def filter(ce: ConditionExpression[From]): QueryBuilder[From] = next(BuilderSupport.filterPage(query, ce))
  override def filter[B](filterExpression: FilterExpression[B])(implicit
    ev: CanFilter[B, Page[Either[DynamoDBError.DecodingError, From]]]
  ): QueryBuilder[From]                                         = next(BuilderSupport.filterPage(query, filterExpression))

  override def startKey(exclusiveStartKey: LastEvaluatedKey): QueryBuilder[From]            = next(
    query.startKey(exclusiveStartKey)
  )
  override def capacity(capacity: ReturnConsumedCapacity): QueryBuilder[From]               = next(query.capacity(capacity))
  override def consistency(consistency: ConsistencyMode): QueryBuilder[From]                = next(query.consistency(consistency))
  override def indexName(indexName: String): QueryBuilder[From]                             = next(query.indexName(indexName))
  override def withRetryPolicy(policy: RetryPolicy): QueryBuilder[From]                     = next(query.withRetryPolicy(policy))
  override def sortOrder(ascending: Boolean): QueryBuilder[From]                            = next(query.sortOrder(ascending))
  // A Low-Level key condition, e.g. `$("id").partitionKey === "x"`; the High-Level one is `whereKey(DdbKeyExpr)`.
  override def whereKey[F](keyConditionExpression: KeyConditionExpr[F]): QueryBuilder[From] =
    next(query.whereKey(keyConditionExpression))
  override def selectAllAttributes: QueryBuilder[From]                                      = next(query.selectAllAttributes)
  override def selectAllProjectedAttributes: QueryBuilder[From]                             = next(query.selectAllProjectedAttributes)
  override def selectSpecificAttributes: QueryBuilder[From]                                 = next(query.selectSpecificAttributes)
  override def selectCount: QueryBuilder[From]                                              = next(query.selectCount)
}

/**
 * The `ReturnValues` a High-Level write's `.returning` accepts, per operation - checked at compile time
 * on the value's own type, so pass a literal (`ReturnValues.AllOld`). Narrower than the Low-Level set:
 * `UpdatedOld` / `UpdatedNew` return only the updated attributes, which don't decode into the model.
 */
@implicitNotFound(
  "${R} isn't valid here: put / deleteFrom accept only ReturnValues.AllOld; update accepts ReturnValues.AllOld " +
    "or AllNew (UpdatedOld / UpdatedNew return only the updated attributes, which don't decode into the model). " +
    "Pass the value itself (e.g. ReturnValues.AllOld), not a value typed ReturnValues"
)
sealed trait TableReturnValues[Op <: WriteOp, R <: ReturnValues]

object TableReturnValues {
  implicit val putAllOld: TableReturnValues[WriteOp.Put, ReturnValues.AllOld.type]       =
    new TableReturnValues[WriteOp.Put, ReturnValues.AllOld.type] {}
  implicit val deleteAllOld: TableReturnValues[WriteOp.Delete, ReturnValues.AllOld.type] =
    new TableReturnValues[WriteOp.Delete, ReturnValues.AllOld.type] {}
  implicit val updateAllOld: TableReturnValues[WriteOp.Update, ReturnValues.AllOld.type] =
    new TableReturnValues[WriteOp.Update, ReturnValues.AllOld.type] {}
  implicit val updateAllNew: TableReturnValues[WriteOp.Update, ReturnValues.AllNew.type] =
    new TableReturnValues[WriteOp.Update, ReturnValues.AllNew.type] {}
}

/**
 * Returned by [[DdbExprApiSyntax.put]] / [[DdbExprApiSyntax.update]] / [[DdbExprApiSyntax.deleteFrom]]:
 * a [[zio.dynamodb.WriteBuilder]] whose `.returning` decodes the returned item with the table's codec
 * (`Left` when it doesn't decode), and whose `.where` also accepts [[DdbExpr]] / `SchemaExpr`
 * conditions.
 */
final class TableWriteBuilder[From, Out, Op <: WriteOp] private[ddbexpr] (
  private[ddbexpr] val table: Table[From],
  write0: DynamoDBQuery[From, Option[Item]],
  finish0: Option[Item] => Out
) extends WriteBuilder[From, Out, Op](
      write0,
      finish0
    ) {

  /** See `WriteBuilder.where`. */
  def where(expr: DdbExpr[From, Boolean]): ConditionalTableWriteBuilder[From, Out, Op]           =
    where(BuilderSupport.condition(expr, table))
  def where(se: SchemaExpr[From, Boolean]): ConditionalTableWriteBuilder[From, Out, Op]          = where(DdbExpr.Builtin(se))
  override def where(ce: ConditionExpression[From]): ConditionalTableWriteBuilder[From, Out, Op] =
    new ConditionalTableWriteBuilder[From, Out, Op](table, WriteBuilder.conditional(write, ce), finish)

  /**
   * Running it gives the item DynamoDB returns, decoded with the table's codec (`None` when it returns
   * none, `Left` when it doesn't decode); the accepted `ReturnValues` are checked at compile time -
   * see [[TableReturnValues]].
   */
  def returning[R <: ReturnValues](rv: R)(implicit
    valid: TableReturnValues[Op, R]
  ): TableWriteBuilder[From, Option[Either[DynamoDBError.DecodingError, From]], Op] =
    new TableWriteBuilder[From, Option[Either[DynamoDBError.DecodingError, From]], Op](
      table,
      write.returns(rv),
      table.decodeReturned
    )

  override def capacity(capacity: ReturnConsumedCapacity): TableWriteBuilder[From, Out, Op]        =
    new TableWriteBuilder[From, Out, Op](table, write.capacity(capacity), finish)
  override def metrics(itemMetrics: ReturnItemCollectionMetrics): TableWriteBuilder[From, Out, Op] =
    new TableWriteBuilder[From, Out, Op](table, write.metrics(itemMetrics), finish)
  override def withRetryPolicy(policy: RetryPolicy): TableWriteBuilder[From, Out, Op]              =
    new TableWriteBuilder[From, Out, Op](table, write.withRetryPolicy(policy), finish)
}

/** A [[TableWriteBuilder]] with a condition - see [[ConditionalWriteBuilder]]. */
final class ConditionalTableWriteBuilder[From, Out, Op <: WriteOp] private[ddbexpr] (
  private[ddbexpr] val table: Table[From],
  write0: DynamoDBQuery[From, Option[Item]],
  finish0: Option[Item] => Out
) extends ConditionalWriteBuilder[From, Out](
      write0,
      finish0
    ) {

  /** See `ConditionalWriteBuilder.where`. */
  def where(expr: DdbExpr[From, Boolean]): ConditionalTableWriteBuilder[From, Out, Op]           =
    where(BuilderSupport.condition(expr, table))
  def where(se: SchemaExpr[From, Boolean]): ConditionalTableWriteBuilder[From, Out, Op]          = where(DdbExpr.Builtin(se))
  override def where(ce: ConditionExpression[From]): ConditionalTableWriteBuilder[From, Out, Op] =
    new ConditionalTableWriteBuilder[From, Out, Op](table, write.withCondition(ce), finish)

  override def withoutItemOnConditionFailure: ConditionalTableWriteBuilder[From, Out, Op] =
    new ConditionalTableWriteBuilder[From, Out, Op](table, WriteBuilder.withoutItemOnConditionFailure(write), finish)

  /** See [[TableWriteBuilder.returning]]. */
  def returning[R <: ReturnValues](rv: R)(implicit
    valid: TableReturnValues[Op, R]
  ): ConditionalTableWriteBuilder[From, Option[Either[DynamoDBError.DecodingError, From]], Op] =
    new ConditionalTableWriteBuilder[From, Option[Either[DynamoDBError.DecodingError, From]], Op](
      table,
      write.returns(rv),
      table.decodeReturned
    )

  override def capacity(capacity: ReturnConsumedCapacity): ConditionalTableWriteBuilder[From, Out, Op]        =
    new ConditionalTableWriteBuilder[From, Out, Op](table, write.capacity(capacity), finish)
  override def metrics(itemMetrics: ReturnItemCollectionMetrics): ConditionalTableWriteBuilder[From, Out, Op] =
    new ConditionalTableWriteBuilder[From, Out, Op](table, write.metrics(itemMetrics), finish)
  override def withRetryPolicy(policy: RetryPolicy): ConditionalTableWriteBuilder[From, Out, Op]              =
    new ConditionalTableWriteBuilder[From, Out, Op](table, write.withRetryPolicy(policy), finish)
}

/**
 * High-level CRUD API backed by [[DdbExpr]] condition expressions and [[DdbKeyExpr]]
 *  key condition expressions.
 *
 *  Each operation takes a [[Table]] rather than a bare table name: build one
 *  `Table[A]("name")` per table - only `Schema[A]` is needed implicitly (from `derives
 *  Schema`); attach any deriver configuration with `Table`'s `.deriving(...)`. Its codec is
 *  derived once and held on the value. Passing the `Table` rather than a `String` is also
 *  what lets `A` be inferred for `query` / `scan`, which otherwise mention it nowhere in
 *  their arguments.
 *
 *  `query` / `scan` return a [[QueryBuilder]] / [[ScanBuilder]]; `put` / `update` /
 *  `deleteFrom` return a [[TableWriteBuilder]]. Chain `.whereKey` / `.filter` / `.where` on
 *  them - each is interpreted with the table's deriver configuration, so filtered and
 *  conditioned attribute names and literal encodings match what `put` writes for the item
 *  body. The builders are themselves [[DynamoDBQuery]] values, so they run and compose
 *  directly, and request parameters such as `.startKey` return the same builder.
 *
 *  All ZIO Blocks [[zio.blocks.schema.Optic]] operators (===, >, <, >=, <=) encode sealed-trait
 *  literals correctly. Since zio-blocks v0.0.47
 *  [[zio.blocks.schema.DynamicSchemaExpr.Literal]] carries a [[zio.blocks.schema.Schema]], the
 *  interpreter derives a [[zio.dynamodb.blocks.schema.DynamoDBCodec]] at evaluation time -
 *  `enumValuesAsStrings` and other encoding rules are preserved automatically.
 *
 *  Usage:
 *  {{{
 *    import DdbExprApi._
 *    import DdbKeyExpr._
 *    import DdbExpr.{ DdbExprBoolSyntax, OpticDdbExprOps, OpticStringDdbExprOps, SchemaExprBoolBridge }
 *
 *    val tasks = Table[Task]("tasks")
 *
 *    // CRUD
 *    DdbExprApi.put(tasks, task)
 *    DdbExprApi.get(tasks)(Task.id.partitionKey === "t1")
 *    DdbExprApi.deleteFrom(tasks)(Task.id.partitionKey === "t1")
 *
 *    // scalars and sealed traits - ZB Optic operators, lifted to Builtin
 *    DdbExprApi.scan(tasks, 20).filter(Task.score > 0)
 *    DdbExprApi.scan(tasks, 20).filter(Task.priority === Priority.High)
 *
 *    // DDB functions + combinators
 *    DdbExprApi.query(tasks, 20)
 *      .whereKey(Task.id.partitionKey === "alice" && Task.score.sortKey > 10)
 *      .filter(Task.name.beginsWith("A") && Task.score.between(1, 100))
 *  }}}
 *
 *  `.whereKey` / `.filter` / `.where` on the builders take `DdbKeyExpr` / `DdbExpr` /
 *  `SchemaExpr` through overloads on the builder, each interpreting the argument against the
 *  calling table's configuration. An argument that can't be interpreted (e.g. an optic that
 *  doesn't resolve to an attribute) fails the query when it runs, before any request is sent.
 */
trait DdbExprApiSyntax {

  // Re-export of the package-level `Table` so `DdbExprApi.Table` / `dsl.Table` (and an
  // unqualified `Table` under `import DdbExprApi._` / `import dsl._`) all resolve to the
  // single canonical type - it stays package-level rather than nested here because this
  // trait is mixed into more than one object (DdbExprApi, dsl), and a nested class would
  // give each a distinct path-dependent `Table`.
  final type Table[From] = zio.dynamodb.blocks.schema.ddbexpr.Table[From]
  final val Table: zio.dynamodb.blocks.schema.ddbexpr.Table.type = zio.dynamodb.blocks.schema.ddbexpr.Table

  // -- CRUD operations ----------------------------------------------------------

  /** Writes `a` with the table's codec, replacing any item with the same key. */
  def put[A](table: Table[A], a: A): TableWriteBuilder[A, Unit, WriteOp.Put] =
    new TableWriteBuilder[A, Unit, WriteOp.Put](
      table,
      table.encodeEither(a) match {
        case Right(encodedItem) => DynamoDBQuery.PutItem(table.name, encodedItem)
        case Left(err)          => DynamoDBQuery.fail(err)
      },
      WriteBuilder.discard
    )

  /** `None` when there is no item with that key, `Left` when the stored item doesn't decode as `From`. */
  def get[From](
    table: Table[From]
  )(
    keyExpr: DdbKeyExpr.PrimaryKey[From]
  ): DynamoDBQuery[From, Option[Either[DynamoDBError.DecodingError, From]]] = {
    val entry = table.entry
    DdbKeyExprInterpreter.toPrimaryKeyExpr(keyExpr, table.exprCtx) match {
      case Right(pkExpr) =>
        DynamoDBQuery
          .getItem(table.name, pkExpr.asAttrMap, entry.projections: _*)
          .map(_.map(BuilderSupport.decode(table, _)))
      case Left(error)   =>
        DynamoDBQuery.fail(error)
    }
  }

  /**
   * Reads the key of each value in one `BatchGetItem` and decodes each item on its own (see [[Batch.DecodedGetResult]]);
   * leftovers come back as the values themselves, so they can be passed to the same call again. Keys are resolved
   * through the table's codec, so renamed key attributes match; a key that doesn't resolve, or a key shared by several
   * values (a batch get can't hold the same key twice), fails the batch when it runs, with every such key reported.
   * Should DynamoDB ever return an unprocessed key that wasn't in the request, the outcome is `Failed`, with a cause
   * naming it. As with `batchGetItem`, more than 100 keys fails with an `InvalidBatch` problem before anything is
   * sent, and the batch's request parameters (`.consistency`, `.withBatchUnprocessedRetryPolicy`, `.withRetryPolicy`,
   * `.capacity`) go on the result.
   */
  def batchGet[K, From](table: Table[From])(values: Iterable[K])(
    key: K => DdbKeyExpr.PrimaryKey[From]
  ): DynamoDBQuery[From, Batch.DecodedGetResult[K, From]] = {
    // Leftovers are matched back to the values by position when the result is decoded, so a collection that could change
    // after this call is copied.
    val stable: Iterable[K] = values match {
      case immutableValues: scala.collection.immutable.Iterable[K @unchecked] => immutableValues
      case other                                                              => Chunk.fromIterable(other)
    }
    val projections         = table.entry.projections.toList
    val builder             = new DynamoDBQuery.BatchGetItem.Builder
    stable.foreach { value =>
      DdbKeyExprInterpreter.toPrimaryKeyExpr(key(value), table.exprCtx) match {
        case Right(pkExpr) => builder.add(DynamoDBQuery.GetItem(table.name, pkExpr.asAttrMap, projections))
        case Left(error)   => builder.addError(Some(error))
      }
    }
    val batch               = builder.result()
    batch.map(BuilderSupport.decodeBatch(table, stable, batch.orderedGetItems))
  }

  /**
   * Never retries automatically, unlike other operations — `action` may be a delta
   * (`.add`/`.increment`/`.decrement`/`.appendList`/`.prependList`), and retrying one after an
   * ambiguous-outcome failure can double-apply it. Attach a policy explicitly via
   * `.withRetryPolicy(...)` on the resulting query only when `action` is idempotent
   * (`.set`/`.remove`/`.deleteFromSet`).
   */
  def update[From](table: Table[From])(keyExpr: DdbKeyExpr.PrimaryKey[From])(
    action: DdbUpdateExpr[From]
  ): TableWriteBuilder[From, Unit, WriteOp.Update] =
    new TableWriteBuilder[From, Unit, WriteOp.Update](
      table,
      DdbKeyExprInterpreter.toPrimaryKeyExpr(keyExpr, table.exprCtx) match {
        case Right(pkExpr) =>
          DynamoDBQuery.UpdateItem(
            table.name,
            pkExpr.asAttrMap,
            UpdateExpression(DdbUpdateExprInterpreter.toAction(action, table.exprCtx))
          )
        case Left(error)   =>
          BuilderSupport.keyFailed(
            error,
            UpdateExpression.collectFailures(DdbUpdateExprInterpreter.toAction(action, table.exprCtx))
          )
      },
      WriteBuilder.discard
    )

  def deleteFrom[From](
    table: Table[From]
  )(keyExpr: DdbKeyExpr.PrimaryKey[From]): TableWriteBuilder[From, Unit, WriteOp.Delete] =
    new TableWriteBuilder[From, Unit, WriteOp.Delete](
      table,
      DdbKeyExprInterpreter.toPrimaryKeyExpr(keyExpr, table.exprCtx) match {
        case Right(pkExpr) =>
          DynamoDBQuery.DeleteItem(table.name, pkExpr.asAttrMap)
        case Left(error)   =>
          DynamoDBQuery.fail(error)
      },
      WriteBuilder.discard
    )

  /**
   * A condition-only transact-write action with no mutation of its own — guards the whole
   *  transaction on `table`'s state at `keyExpr` without writing anything itself. Interprets
   *  `condition` with `table`'s deriver configuration, exactly like `.where` on [[TableWriteBuilder]].
   *  A bare `SchemaExpr[From, Boolean]` (e.g. `Account.status === "open"`) works here too. See
   *  [[ConditionCheckBuilder]] for the item a failed check returns.
   */
  def conditionCheck[From](table: Table[From])(keyExpr: DdbKeyExpr.PrimaryKey[From])(
    condition: DdbExpr[From, Boolean]
  ): ConditionCheckBuilder[From] =
    new ConditionCheckBuilder[From](
      DdbKeyExprInterpreter.toPrimaryKeyExpr(keyExpr, table.exprCtx) match {
        case Right(pkExpr) =>
          DynamoDBQuery.ConditionCheck(
            table.name,
            pkExpr.asAttrMap,
            BuilderSupport.condition(condition, table),
            returnValuesOnConditionCheckFailure = DynamoDBQuery.itemOnFailure
          )
        case Left(error)   =>
          BuilderSupport.keyFailed(
            error,
            ConditionExpression.collectFailures(BuilderSupport.condition(condition, table))
          )
      }
    )

  /**
   * A query on `table`; running it gives one `Page[Either[DynamoDBError.DecodingError, From]]`, each item decoded on
   * its own, so one that doesn't decode is a `Left` in the page, not a failed effect. Needs `.whereKey`.
   */
  def query[From](table: Table[From], limit: Int): QueryBuilder[From] =
    new QueryBuilder(table, DynamoDBQuery.query(table.name, limit))

  /** A scan of `table`; running it gives one page of items, decoded item by item like [[query]]'s. */
  def scan[From](table: Table[From], limit: Int): ScanBuilder[From] =
    new ScanBuilder(table, DynamoDBQuery.scan(table.name, limit))
}

/**
 * The [[DdbExprApiSyntax]] singleton - `import DdbExprApi._` for explicit-object-style
 * access; see the `dsl` facade for the single-import alternative.
 */
object DdbExprApi extends DdbExprApiSyntax
