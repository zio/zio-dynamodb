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

import scala.compiletime.uninitialized

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scanamo._
import org.scanamo.syntax._
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model._
import zio.blocks.schema.{ CompanionOptics, NameMapper }
import zio.dynamodb.BenchmarkDomain._
import zio.dynamodb.blocks.schema.ddbexpr.{ DdbExprApi, DdbKeyExpr }
import zio.dynamodb.blocks.schema.ddbexpr.DdbExprApi._
import zio.dynamodb.blocks.schema.ddbexpr.DdbKeyExpr._
import zio.dynamodb.blocks.schema.ddbexpr.DdbExpr.OpticUpdateOps // .set on an optic
import zio.dynamodb.blocks.schema.{ DynamoDBCodec, DynamoDBCodecDeriver }

import org.openjdk.jmh.annotations.{ Benchmark, Setup, Warmup }
import java.lang.reflect.{ InvocationHandler, Method, Proxy }
import scala.collection.JavaConverters._

/**
 * Full effect-stack throughput for the High Level API using canned responses.
 *
 * Measures:
 *   - Query / expression construction
 *   - Schema codec encode / decode
 *   - CE IO monad overhead
 *   - Any library-specific wiring
 *
 * Network and DynamoDB are excluded: both backends return a pre-built response
 * immediately without any I/O.
 *
 * Comparison: blocks-dynamodb (CE) vs Scanamo (sync wrapped in IO.delay).
 *
 * Run with:
 * {{{
 *   sbt "benchmarks/jmh:run CeEffectStackBench"
 * }}}
 */
@Warmup(iterations = 10, time = 1, timeUnit = java.util.concurrent.TimeUnit.SECONDS)
class CeEffectStackBench extends BaseBenchmark {

  private val TABLE     = "users"
  private val BIG_TABLE = "products"
  private val personId  = 12345678901L
  private val person    = Person(personId, "John", 30, Some("123 Main St"))
  private val newName   = "Johnny"

  private val bigRecord = BigRecord.sample
  private val bigId     = bigRecord.id

  // ── Canned AWS responses ────────────────────────────────────────────────

  private val awsItem: java.util.Map[String, AttributeValue] = Map(
    "id"      -> AttributeValue.builder().n(personId.toString).build(),
    "name"    -> AttributeValue.builder().s("John").build(),
    "age"     -> AttributeValue.builder().n("30").build(),
    "address" -> AttributeValue.builder().s("123 Main St").build()
  ).asJava

  private val cannedGetResponse: GetItemResponse =
    GetItemResponse.builder().item(awsItem).build()

  private val cannedPutResponse: PutItemResponse =
    PutItemResponse.builder().build()

  // update returns ALL_NEW — the Person after the SET action (`name` = newName), so the
  // fixture is a response DynamoDB could actually produce for the update under test.
  private val awsItemAfterUpdate: java.util.Map[String, AttributeValue] = Map(
    "id"      -> AttributeValue.builder().n(personId.toString).build(),
    "name"    -> AttributeValue.builder().s(newName).build(),
    "age"     -> AttributeValue.builder().n("30").build(),
    "address" -> AttributeValue.builder().s("123 Main St").build()
  ).asJava

  private val cannedUpdateResponse: UpdateItemResponse =
    UpdateItemResponse.builder().attributes(awsItemAfterUpdate).build()

  // BigRecord canned GET responses — each library reads back a payload in its own
  // native wire shape, produced by that library's own encoder.
  private val zioBlocksBigCodec: DynamoDBCodec[BigRecord] =
    BigRecord.blocksSchema.deriving(DynamoDBCodecDeriver).derive

  private val bigItemBlocks: Item =
    FromAttributeValue.attrMapFromAttributeValue
      .fromAttributeValue(zioBlocksBigCodec.encoder(bigRecord))
      .fold(e => sys.error(s"blocks BigRecord encode failed: $e"), identity)

  private val cannedGetResponseBigBlocks: GetItemResponse =
    GetItemResponse.builder().item(AwsCodecs.toAwsItem(bigItemBlocks)).build()

  private val cannedGetResponseBigScanamo: GetItemResponse =
    GetItemResponse.builder().item(ScanamoCodec.bigRecord.write(bigRecord).toAttributeValue.m()).build()

  // A page of five BigRecords for the High-Level query / scan run benchmarks, so decoding is included.
  private val bigPageItems = java.util.Collections.nCopies(5, AwsCodecs.toAwsItem(bigItemBlocks))

  private val cannedQueryResponseBig: QueryResponse =
    QueryResponse.builder().items(bigPageItems).count(5).scannedCount(5).build()

  private val cannedScanResponseBig: ScanResponse =
    ScanResponse.builder().items(bigPageItems).count(5).scannedCount(5).build()

  // BigRecord after the 12-field update below - 7 top-level fields and 5 nested ones, across
  // String / Int / Long / Double / Boolean and an enum. Returned as ALL_NEW in each library's
  // own wire shape, since Scanamo's update always decodes the updated item.
  private val bigRecordUpdated: BigRecord = bigRecord.copy(
    name = "Widget Assembly, Deluxe Mk II",
    description = "Revised housing; extended warranty now standard.",
    priority = Priority.Critical,
    quantityOnHand = 1_100,
    reorderPoint = 250,
    discontinued = true,
    averageRating = 4.41,
    billingAddress = bigRecord.billingAddress.copy(city = "Oakland"),
    price = bigRecord.price.copy(amountMinor = 139_99L),
    audit = bigRecord.audit.copy(updatedBy = "pricing-job", version = 8),
    dimensions = bigRecord.dimensions.copy(weightG = 2_450L)
  )

  private val cannedUpdateResponseBigBlocks: UpdateItemResponse =
    UpdateItemResponse
      .builder()
      .attributes(
        AwsCodecs.toAwsItem(
          FromAttributeValue.attrMapFromAttributeValue
            .fromAttributeValue(zioBlocksBigCodec.encoder(bigRecordUpdated))
            .fold(e => sys.error(s"blocks BigRecord encode failed: $e"), identity)
        )
      )
      .build()

  private val cannedEmptyUpdateResponse: UpdateItemResponse = UpdateItemResponse.builder().build()

  private val cannedUpdateResponseBigScanamo: UpdateItemResponse =
    UpdateItemResponse.builder().attributes(ScanamoCodec.bigRecord.write(bigRecordUpdated).toAttributeValue.m()).build()

  // ── blocks-dynamodb CE interpreter ─────────────────────────────────────

  // Stub AwsDynamoDB[IO]: returns canned responses as already-completed IO.pure
  // values — zero async dispatch, isolates effect-stack overhead.
  private val stubDynamo: AwsDynamoDB[IO] = new AwsDynamoDB[IO] {
    private def unsupported                                                                = IO.raiseError[Nothing](new UnsupportedOperationException("stub"))
    def getItem(req: GetItemRequest): IO[GetItemResponse]                                  =
      IO.pure(if (req.tableName == BIG_TABLE) cannedGetResponseBigBlocks else cannedGetResponse)
    def putItem(req: PutItemRequest): IO[PutItemResponse]                                  = IO.pure(cannedPutResponse)
    def updateItem(req: UpdateItemRequest): IO[UpdateItemResponse]                         =
      IO.pure(
        if (req.tableName != BIG_TABLE) cannedUpdateResponse
        // DynamoDB returns no attributes unless asked for them
        else if (req.returnValues == ReturnValue.ALL_NEW) cannedUpdateResponseBigBlocks
        else cannedEmptyUpdateResponse
      )
    def deleteItem(req: DeleteItemRequest): IO[DeleteItemResponse]                         = unsupported
    def batchGetItem(req: BatchGetItemRequest): IO[BatchGetItemResponse]                   = unsupported
    def batchWriteItem(req: BatchWriteItemRequest): IO[BatchWriteItemResponse]             = unsupported
    def query(req: QueryRequest): IO[QueryResponse]                                        =
      if (req.tableName == BIG_TABLE) IO.pure(cannedQueryResponseBig) else unsupported
    def scan(req: ScanRequest): IO[ScanResponse]                                           =
      if (req.tableName == BIG_TABLE) IO.pure(cannedScanResponseBig) else unsupported
    def createTable(req: CreateTableRequest): IO[CreateTableResponse]                      = unsupported
    def deleteTable(req: DeleteTableRequest): IO[DeleteTableResponse]                      = unsupported
    def describeTable(req: DescribeTableRequest): IO[DescribeTableResponse]                = unsupported
    def transactGetItems(req: TransactGetItemsRequest): IO[TransactGetItemsResponse]       = unsupported
    def transactWriteItems(req: TransactWriteItemsRequest): IO[TransactWriteItemsResponse] = unsupported
  }

  private val interpreter = new CEInterpreter[IO](stubDynamo)

  // Same stub, with an active defaultRetryPolicy — isolates the per-call cost of having a
  // retry policy attached at all (withRetryF's extra indirection), independent of whether any
  // call actually retries. Every call here still succeeds on the first attempt.
  private val interpreterWithRetryPolicy =
    new CEInterpreter[IO](stubDynamo, defaultRetryPolicy = Some(CERetryPolicies.fullJitter[IO]()))

  // Optic for DdbExprApi.get — provides Person.id lens via CompanionOptics macro.
  private object PersonOps extends CompanionOptics[Person] {
    val id   = $(_.id)
    val name = $(_.name)
    val age  = $(_.age)
  }

  private object BigRecordOps extends CompanionOptics[BigRecord] {
    val id           = $(_.id)
    val name         = $(_.name)
    val priority     = $(_.priority)          // sealed-trait (enum) field — case name remaps under caseNameMapper
    val auditVersion = $(_.audit.version)     // 2-segment Lens through a plain nested record
    val priceMinor   = $(_.price.amountMinor) // 2-segment; remaps under SnakeCase (amount_minor)

    // The rest of the 12-field update
    val description    = $(_.description)
    val quantityOnHand = $(_.quantityOnHand)
    val reorderPoint   = $(_.reorderPoint)
    val discontinued   = $(_.discontinued)
    val averageRating  = $(_.averageRating)
    val billingCity    = $(_.billingAddress.city)
    val auditUpdatedBy = $(_.audit.updatedBy)
    val weightG        = $(_.dimensions.weightG)
  }

  private def blocksUpdateBig12Action =
    BigRecordOps.name.set(bigRecordUpdated.name) +
      BigRecordOps.description.set(bigRecordUpdated.description) +
      BigRecordOps.priority.set(bigRecordUpdated.priority) +
      BigRecordOps.quantityOnHand.set(bigRecordUpdated.quantityOnHand) +
      BigRecordOps.reorderPoint.set(bigRecordUpdated.reorderPoint) +
      BigRecordOps.discontinued.set(bigRecordUpdated.discontinued) +
      BigRecordOps.averageRating.set(bigRecordUpdated.averageRating) +
      BigRecordOps.billingCity.set(bigRecordUpdated.billingAddress.city) +
      BigRecordOps.priceMinor.set(bigRecordUpdated.price.amountMinor) +
      BigRecordOps.auditVersion.set(bigRecordUpdated.audit.version) +
      BigRecordOps.auditUpdatedBy.set(bigRecordUpdated.audit.updatedBy) +
      BigRecordOps.weightG.set(bigRecordUpdated.dimensions.weightG)

  private def scanamoUpdateBig12Expression = {
    import org.scanamo.query.AttributeName
    set("name", bigRecordUpdated.name) and
      set("description", bigRecordUpdated.description) and
      set("priority", bigRecordUpdated.priority)(using ScanamoCodec.priority) and
      set("quantityOnHand", bigRecordUpdated.quantityOnHand) and
      set("reorderPoint", bigRecordUpdated.reorderPoint) and
      set("discontinued", bigRecordUpdated.discontinued) and
      set("averageRating", bigRecordUpdated.averageRating) and
      set(AttributeName.of("billingAddress") \ "city", bigRecordUpdated.billingAddress.city) and
      set(AttributeName.of("price") \ "amountMinor", bigRecordUpdated.price.amountMinor) and
      set(AttributeName.of("audit") \ "version", bigRecordUpdated.audit.version) and
      set(AttributeName.of("audit") \ "updatedBy", bigRecordUpdated.audit.updatedBy) and
      set(AttributeName.of("dimensions") \ "weightG", bigRecordUpdated.dimensions.weightG)
  }

  // ── Scanamo sync wrapped in IO.delay ────────────────────────────────────

  // Stub DynamoDbClient (sync) via Java Proxy — only getItem / putItem need to
  // return real responses; all other operations are unused in these benchmarks.
  private val stubSyncHandler: InvocationHandler = new InvocationHandler {
    def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
      method.getName match {
        case "getItem"     =>
          if (args(0).asInstanceOf[GetItemRequest].tableName == BIG_TABLE) cannedGetResponseBigScanamo
          else cannedGetResponse
        case "putItem"     => cannedPutResponse
        case "updateItem"  =>
          if (args(0).asInstanceOf[UpdateItemRequest].tableName == BIG_TABLE) cannedUpdateResponseBigScanamo
          else cannedUpdateResponse
        case "serviceName" => "dynamodb"
        case "close"       => null
        case name          => throw new UnsupportedOperationException(s"Stub: $name not implemented")
      }
  }

  private val stubSyncClient: DynamoDbClient = Proxy
    .newProxyInstance(
      classOf[DynamoDbClient].getClassLoader,
      Array(classOf[DynamoDbClient]),
      stubSyncHandler
    )
    .asInstanceOf[DynamoDbClient]

  private val scanamo = Scanamo(stubSyncClient)

  private val scanamoTable    = org.scanamo.Table[Person](TABLE)(using ScanamoCodec.person)
  private val bigScanamoTable = org.scanamo.Table[BigRecord](BIG_TABLE)(using ScanamoCodec.bigRecord)

  private val personDdbTable = DdbExprApi.Table[Person](TABLE)
  private val bigDdbTable    = DdbExprApi.Table[BigRecord](BIG_TABLE)

  // Same table, snake_case field-name mapper - makes path resolution do real remapping
  // (amountMinor -> amount_minor) rather than identity.
  private val bigDdbTableSnake =
    DdbExprApi.Table(
      BIG_TABLE,
      BigRecord.blocksSchema.deriving(DynamoDBCodecDeriver.withFieldNameMapper(NameMapper.SnakeCase)).derive
    )

  // Same table, snake_case case-name mapper - an update SET of a sealed-trait field encodes its
  // operand through a non-identity codec (Priority.High -> "high").
  private val bigDdbTablePriorityCase =
    DdbExprApi.Table(
      BIG_TABLE,
      BigRecord.blocksSchema.deriving(DynamoDBCodecDeriver.withCaseNameMapper(NameMapper.SnakeCase)).derive
    )

  // ── Step 2: pre-built queries (set in @Setup) ───────────────────────────

  private var prebuiltGetQuery: DynamoDBQuery[Person, Option[Either[DynamoDBError.DecodingError, Person]]]          =
    uninitialized
  private var prebuiltPutQuery: DynamoDBQuery[Person, Unit]                                                         = uninitialized
  private var prebuiltUpdateQuery: DynamoDBQuery[Person, Unit]                                                      = uninitialized
  // UpdateItem never falls back to defaultRetryPolicy (Interpreter.withExplicitRetryOnly) —
  // the only way it ever retries is an explicit request-level policy, so that's what this
  // isolates, unlike Get/Put's interpreterWithRetryPolicy counterparts below.
  private var prebuiltUpdateQueryWithRetryPolicy: DynamoDBQuery[Person, Unit]                                       = uninitialized
  private var prebuiltBigGetQuery: DynamoDBQuery[BigRecord, Option[Either[DynamoDBError.DecodingError, BigRecord]]] =
    uninitialized
  private var prebuiltBigPutQuery: DynamoDBQuery[BigRecord, Unit]                                                   = uninitialized
  private var prebuiltBigQuery: DynamoDBQuery[BigRecord, Page[Either[DynamoDBError.DecodingError, BigRecord]]]      =
    uninitialized
  private var prebuiltBigScan: DynamoDBQuery[BigRecord, Page[Either[DynamoDBError.DecodingError, BigRecord]]]       =
    uninitialized

  @Setup def setup(): Unit = {
    prebuiltGetQuery = DdbExprApi.get(personDdbTable)(PersonOps.id.partitionKey === personId)
    prebuiltPutQuery = DdbExprApi.put(personDdbTable, person)
    prebuiltUpdateQueryWithRetryPolicy = DdbExprApi
      .update(personDdbTable)(PersonOps.id.partitionKey === personId)(PersonOps.name.set(newName))
      .withRetryPolicy(RetryPolicy.fullJitter())
    prebuiltUpdateQuery =
      DdbExprApi.update(personDdbTable)(PersonOps.id.partitionKey === personId)(PersonOps.name.set(newName))
    prebuiltBigGetQuery = DdbExprApi.get(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)
    prebuiltBigPutQuery = DdbExprApi.put(bigDdbTable, bigRecord)
    prebuiltBigQuery = DdbExprApi
      .query(bigDdbTable, 20)
      .whereKey(BigRecordOps.id.partitionKey === bigId)
      .filter(BigRecordOps.auditVersion > 0)
    prebuiltBigScan = DdbExprApi.scan(bigDdbTable, 20).filter(BigRecordOps.auditVersion > 0)

    // The read benchmarks must really decode a page, or they measure an error path.
    for ((name, page) <- List("query" -> blocksQueryBigPrebuilt, "scan" -> blocksScanBigPrebuilt))
      if (page.items != zio.blocks.chunk.Chunk.fill(5)(Right(bigRecord)))
        sys.error(s"blocks $name page did not decode five BigRecords: ${page.items}")

    // Both sides must really decode the updated record, or the comparison measures an error path.
    val blocksResult  = blocksUpdateBig12
    val scanamoResult = scanamoUpdateBig12
    if (!blocksResult.contains(Right(bigRecordUpdated)))
      sys.error(s"blocksUpdateBig12 did not decode the updated record: $blocksResult")
    if (!scanamoResult.contains(bigRecordUpdated))
      sys.error(s"scanamoUpdateBig12 did not decode the updated record: $scanamoResult")
  }

  // ── Benchmarks ──────────────────────────────────────────────────────────

  /** blocks-dynamodb: typed HL get via CE interpreter with canned response. */
  @Benchmark def blocksGet: Option[Either[DynamoDBError.DecodingError, Person]] =
    interpreter
      .run(DdbExprApi.get(personDdbTable)(PersonOps.id.partitionKey === personId))
      .unsafeRunSync()

  /** blocks-dynamodb: typed HL put via CE interpreter with canned response. */
  @Benchmark def blocksPut: Unit =
    interpreter
      .run(DdbExprApi.put(personDdbTable, person))
      .unsafeRunSync()

  /** Scanamo: typed get wrapped in IO.delay. */
  @Benchmark def scanamoGet: Option[Either[DynamoReadError, Person]] =
    IO.delay(scanamo.exec(scanamoTable.get("id" === personId))).unsafeRunSync()

  /** Scanamo: typed put wrapped in IO.delay. */
  @Benchmark def scanamoPut: Unit =
    IO.delay(scanamo.exec(scanamoTable.put(person))).unsafeRunSync()

  // ── Step 2: pre-built ───────────────────────────────────────────────────

  /** Step 2: query pre-built in Setup — only IO + interpreter overhead per call. */
  @Benchmark def blocksGetPrebuilt: Option[Either[DynamoDBError.DecodingError, Person]] =
    interpreter.run(prebuiltGetQuery).unsafeRunSync()

  /** Same as blocksGetPrebuilt, but with an active defaultRetryPolicy — see interpreterWithRetryPolicy. */
  @Benchmark def blocksGetPrebuiltWithRetryPolicy: Option[Either[DynamoDBError.DecodingError, Person]] =
    interpreterWithRetryPolicy.run(prebuiltGetQuery).unsafeRunSync()

  /** Step 2: query pre-built in Setup — only IO + interpreter overhead per call. */
  @Benchmark def blocksPutPrebuilt: Unit =
    interpreter.run(prebuiltPutQuery).unsafeRunSync()

  /** Same as blocksPutPrebuilt, but with an active defaultRetryPolicy — see interpreterWithRetryPolicy. */
  @Benchmark def blocksPutPrebuiltWithRetryPolicy: Unit =
    interpreterWithRetryPolicy.run(prebuiltPutQuery).unsafeRunSync()

  // ── Construction-only (no run) — isolates DdbExprApi.get/put allocation ────

  /** Construction only: DdbExprApi.get, never interpreted/run. Isolates query-building cost. */
  @Benchmark def blocksGetConstructOnly: DynamoDBQuery[Person, Option[Either[DynamoDBError.DecodingError, Person]]] =
    DdbExprApi.get(personDdbTable)(PersonOps.id.partitionKey === personId)

  /** Construction only: DdbExprApi.put, never interpreted/run. Isolates query-building cost. */
  @Benchmark def blocksPutConstructOnly: DynamoDBQuery[Person, Unit] =
    DdbExprApi.put(personDdbTable, person)

  // ── update — the only op that renders a full UpdateExpression per call ──────
  // (expression string + ExpressionAttributeNames/Values alias maps). get renders
  // nothing, put sends the whole item; update's rendering cost is otherwise unmeasured.

  @Benchmark def blocksUpdate: Unit =
    interpreter
      .run(DdbExprApi.update(personDdbTable)(PersonOps.id.partitionKey === personId)(PersonOps.name.set(newName)))
      .unsafeRunSync()

  @Benchmark def scanamoUpdate: Either[ScanamoError, Person] =
    IO.delay(scanamo.exec(scanamoTable.update("id" === personId, set("name" -> newName)))).unsafeRunSync()

  @Benchmark def blocksUpdatePrebuilt: Unit =
    interpreter.run(prebuiltUpdateQuery).unsafeRunSync()

  /**
   * Same as blocksUpdatePrebuilt, but with an explicit request-level `.withRetryPolicy(...)` —
   * UpdateItem never falls back to defaultRetryPolicy (see prebuiltUpdateQueryWithRetryPolicy),
   * so this is the only way to isolate the per-call cost of an active policy for this op.
   */
  @Benchmark def blocksUpdatePrebuiltWithRetryPolicy: Unit =
    interpreter.run(prebuiltUpdateQueryWithRetryPolicy).unsafeRunSync()

  /** Construction only of a transaction condition check. */
  @Benchmark def blocksConditionCheckConstructOnly: DynamoDBQuery[_, _] =
    conditionCheck(personDdbTable)(PersonOps.id.partitionKey === personId)(PersonOps.name === newName)

  // -- BigRecord, 12 fields updated at once (7 top-level, 5 nested). Scanamo's update always returns
  //    and decodes the updated item, so blocksUpdateBig12 asks for ALL_NEW too; NoReturn is the
  //    default blocks update, and ConstructOnly isolates path resolution + literal encoding.

  @Benchmark def blocksUpdateBig12: Option[Either[DynamoDBError.DecodingError, BigRecord]] =
    interpreter
      .run(
        DdbExprApi
          .update(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)(blocksUpdateBig12Action)
          .returning(ReturnValues.AllNew)
      )
      .unsafeRunSync()

  @Benchmark def scanamoUpdateBig12: Either[ScanamoError, BigRecord] =
    IO.delay(scanamo.exec(bigScanamoTable.update("id" === bigId, scanamoUpdateBig12Expression))).unsafeRunSync()

  @Benchmark def blocksUpdateBig12NoReturn: Unit =
    interpreter
      .run(DdbExprApi.update(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)(blocksUpdateBig12Action))
      .unsafeRunSync()

  @Benchmark def blocksUpdateBig12ConstructOnly: DynamoDBQuery[BigRecord, Unit] =
    DdbExprApi.update(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)(blocksUpdateBig12Action)

  @Benchmark def blocksUpdateConstructOnly: DynamoDBQuery[Person, Unit] =
    DdbExprApi.update(personDdbTable)(PersonOps.id.partitionKey === personId)(PersonOps.name.set(newName))

  /** Construction only, with a condition — isolates the extra `.where` ConditionExpression cost. */
  @Benchmark def blocksUpdateConditionalConstructOnly: DynamoDBQuery[Person, Unit] =
    DdbExprApi
      .update(personDdbTable)(PersonOps.id.partitionKey === personId)(PersonOps.name.set(newName))
      .where(PersonOps.age > 0)

  /**
   * Construction only: update SET of a sealed-trait (enum) field, identity config —
   *  Priority.High encodes to "High". Control for the caseNameMapper variant below, and
   *  (against blocksUpdateConstructOnly) the enum-operand vs primitive-operand delta.
   */
  @Benchmark def blocksUpdateEnumSetConstructOnly: DynamoDBQuery[BigRecord, Unit] =
    DdbExprApi.update(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)(BigRecordOps.priority.set(Priority.High))

  /**
   * As above with a caseNameMapper — Priority.High encodes to "high", so the operand is
   *  derived through a config-specific codec (DdbUpdateExprInterpreter ctx.encode ->
   *  ExprCtx.codecOf). A/B against blocksUpdateEnumSetConstructOnly isolates that cost.
   */
  @Benchmark def blocksUpdateEnumSetMappedConstructOnly: DynamoDBQuery[BigRecord, Unit] =
    DdbExprApi
      .update(bigDdbTablePriorityCase)(BigRecordOps.id.partitionKey === bigId)(BigRecordOps.priority.set(Priority.High))

  // ── BigRecord (~26 fields, nested + sum types) — realistic-payload variants ─

  @Benchmark def blocksGetBig: Option[Either[DynamoDBError.DecodingError, BigRecord]] =
    interpreter
      .run(DdbExprApi.get(bigDdbTable)(BigRecordOps.id.partitionKey === bigId))
      .unsafeRunSync()

  @Benchmark def blocksPutBig: Unit =
    interpreter
      .run(DdbExprApi.put(bigDdbTable, bigRecord))
      .unsafeRunSync()

  @Benchmark def scanamoGetBig: Option[Either[DynamoReadError, BigRecord]] =
    IO.delay(scanamo.exec(bigScanamoTable.get("id" === bigId))).unsafeRunSync()

  @Benchmark def scanamoPutBig: Unit =
    IO.delay(scanamo.exec(bigScanamoTable.put(bigRecord))).unsafeRunSync()

  @Benchmark def blocksGetBigPrebuilt: Option[Either[DynamoDBError.DecodingError, BigRecord]] =
    interpreter.run(prebuiltBigGetQuery).unsafeRunSync()

  @Benchmark def blocksPutBigPrebuilt: Unit =
    interpreter.run(prebuiltBigPutQuery).unsafeRunSync()

  @Benchmark def blocksGetBigConstructOnly
    : DynamoDBQuery[BigRecord, Option[Either[DynamoDBError.DecodingError, BigRecord]]] =
    DdbExprApi.get(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)

  @Benchmark def blocksPutBigConstructOnly: DynamoDBQuery[BigRecord, Unit] =
    DdbExprApi.put(bigDdbTable, bigRecord)

  // -- BigRecord nested-field expressions - exercises the path walk through the table codec
  //    (Field -> Record -> Field).
  //    blocksUpdateConditionalConstructOnly above is the single-segment (Person.age) control.

  /**
   * Construction only: update + a 2-segment nested-field `.where`, default (identity)
   *  config. Isolates the nested path resolution cost.
   */
  @Benchmark def blocksUpdateBigNestedConditionalConstructOnly: DynamoDBQuery[BigRecord, Unit] =
    DdbExprApi
      .update(bigDdbTable)(BigRecordOps.id.partitionKey === bigId)(BigRecordOps.name.set("Widget"))
      .where(BigRecordOps.auditVersion > 0)

  /**
   * As above but with a snake_case field-name mapper, so the nested path is actually
   *  remapped (price.amountMinor -> price.amount_minor) rather than resolved to itself.
   */
  @Benchmark def blocksUpdateBigNestedConditionalSnakeConstructOnly: DynamoDBQuery[BigRecord, Unit] =
    DdbExprApi
      .update(bigDdbTableSnake)(BigRecordOps.id.partitionKey === bigId)(BigRecordOps.name.set("Widget"))
      .where(BigRecordOps.priceMinor > 0L)

  /** Construction only: scan + a 2-segment nested-field `.filter`, default config. */
  @Benchmark def blocksScanBigNestedFilterConstructOnly
    : DynamoDBQuery[BigRecord, Page[Either[DynamoDBError.DecodingError, BigRecord]]] =
    DdbExprApi.scan(bigDdbTable, 20).filter(BigRecordOps.auditVersion > 0)

  // ── High-Level reads: query construction, and query / scan runs decoding a page of five BigRecords ─

  /** Construction only: query + key condition + a 2-segment nested-field `.filter`. */
  @Benchmark def blocksQueryBigConstructOnly
    : DynamoDBQuery[BigRecord, Page[Either[DynamoDBError.DecodingError, BigRecord]]] =
    DdbExprApi
      .query(bigDdbTable, 20)
      .whereKey(BigRecordOps.id.partitionKey === bigId)
      .filter(BigRecordOps.auditVersion > 0)

  @Benchmark def blocksQueryBigPrebuilt: Page[Either[DynamoDBError.DecodingError, BigRecord]] =
    interpreter.run(prebuiltBigQuery).unsafeRunSync()

  @Benchmark def blocksScanBigPrebuilt: Page[Either[DynamoDBError.DecodingError, BigRecord]] =
    interpreter.run(prebuiltBigScan).unsafeRunSync()

}
