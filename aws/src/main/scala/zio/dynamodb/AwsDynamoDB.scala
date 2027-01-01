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

import software.amazon.awssdk.awscore.exception.AwsServiceException
import software.amazon.awssdk.core.exception.{
  AbortedException,
  ApiCallAttemptTimeoutException,
  ApiCallTimeoutException,
  NonRetryableException,
  RetryableException,
  SdkClientException
}
import java.io.{ IOException, InterruptedIOException, UncheckedIOException }
import java.nio.channels.ClosedByInterruptException
import software.amazon.awssdk.core.SdkBytes
import software.amazon.awssdk.services.dynamodb.model.{
  AttributeDefinition => AwsAttributeDefinition,
  AttributeValue => AwsAttrValue,
  BatchGetItemRequest,
  BatchGetItemResponse,
  BatchWriteItemRequest,
  BatchWriteItemResponse,
  BillingMode => AwsBillingMode,
  Capacity => AwsCapacity,
  ConditionCheck => AwsConditionCheck,
  ConditionalCheckFailedException,
  ConsumedCapacity => AwsConsumedCapacity,
  CreateTableRequest,
  CreateTableResponse,
  Delete => AwsTransactDelete,
  DeleteItemRequest,
  DeleteItemResponse,
  DeleteRequest,
  DeleteTableRequest,
  DeleteTableResponse,
  DescribeTableRequest,
  DescribeTableResponse => AwsDescribeTableResponse,
  Get => AwsTransactGet,
  GetItemRequest,
  GetItemResponse,
  GlobalSecondaryIndex => AwsGlobalSecondaryIndex,
  ItemCollectionMetrics => AwsItemCollectionMetrics,
  KeySchemaElement,
  KeyType,
  KeysAndAttributes,
  LocalSecondaryIndex => AwsLocalSecondaryIndex,
  Projection => AwsProjection,
  ProjectionType => AwsProjectionType,
  ProvisionedThroughput => AwsProvisionedThroughput,
  Put => AwsTransactPut,
  PutItemRequest,
  PutItemResponse,
  PutRequest,
  QueryRequest,
  QueryResponse,
  ReturnConsumedCapacity => AwsReturnConsumedCapacity,
  ReturnItemCollectionMetrics => AwsReturnItemCollectionMetrics,
  ReturnValue => AwsReturnValue,
  ReturnValuesOnConditionCheckFailure => AwsReturnValuesOnConditionCheckFailure,
  SSESpecification => AwsSseSpecification,
  SSEType => AwsSseType,
  ScalarAttributeType,
  ScanRequest,
  ScanResponse,
  Select => AwsSelect,
  TableStatus => AwsTableStatus,
  Tag,
  TransactGetItem,
  TransactGetItemsRequest,
  TransactGetItemsResponse,
  TransactWriteItem => AwsTransactWriteItem,
  TransactWriteItemsRequest,
  TransactWriteItemsResponse,
  TransactionCanceledException,
  Update => AwsTransactUpdate,
  UpdateItemRequest,
  UpdateItemResponse,
  WriteRequest
}
import zio.blocks.chunk.Chunk

import java.util.{ HashMap => JHashMap, Map => JMap }
import scala.jdk.CollectionConverters._

// -- Thin I/O interface --------------------------------------------------

/**
 * A thin wrapper over the AWS SDK's own request/response types — one method per DynamoDB
 * operation, with the raw SDK request in and the raw SDK response out. The only thing that
 * varies between concrete implementations is the return type `F[_]`; `ZioInterpreter`,
 * `CEInterpreter`, and `FutureInterpreter` each supply one built directly from
 * `DynamoDbAsyncClient`.
 */
trait AwsDynamoDB[F[_]] {
  def getItem(req: GetItemRequest): F[GetItemResponse]
  def putItem(req: PutItemRequest): F[PutItemResponse]
  def updateItem(req: UpdateItemRequest): F[UpdateItemResponse]
  def deleteItem(req: DeleteItemRequest): F[DeleteItemResponse]
  def batchGetItem(req: BatchGetItemRequest): F[BatchGetItemResponse]
  def batchWriteItem(req: BatchWriteItemRequest): F[BatchWriteItemResponse]
  def query(req: QueryRequest): F[QueryResponse]
  def scan(req: ScanRequest): F[ScanResponse]
  def createTable(req: CreateTableRequest): F[CreateTableResponse]
  def deleteTable(req: DeleteTableRequest): F[DeleteTableResponse]
  def describeTable(req: DescribeTableRequest): F[AwsDescribeTableResponse]
  def transactGetItems(req: TransactGetItemsRequest): F[TransactGetItemsResponse]
  def transactWriteItems(req: TransactWriteItemsRequest): F[TransactWriteItemsResponse]
}

// -- Pure codecs ---------------------------------------------------------
// Converts zio-dynamodb ADT ↔ AWS SDK types.
// No effects — safe to share across all interpreters.

private[dynamodb] object AwsCodecs {

  // AttributeValue: domain → AWS
  // Note: AttributeValue.Map keys are AttributeValue.String (not Predef.String),
  // because AttributeValue's companion shadows Predef.String.
  def toAwsAttrValue(av: AttributeValue): Option[AwsAttrValue] =
    av match {
      case AttributeValue.String(v)                  => Some(AwsAttrValue.builder().s(v).build())
      case AttributeValue.Number(v)                  => Some(AwsAttrValue.builder().n(v.toString).build())
      case AttributeValue.Bool(v)                    => Some(AwsAttrValue.builder().bool(v).build())
      case AttributeValue.Null                       => Some(AwsAttrValue.builder().nul(true).build())
      case AttributeValue.Binary(v)                  => Some(AwsAttrValue.builder().b(SdkBytes.fromByteArray(v)).build())
      case AttributeValue.BinarySet(v) if v.nonEmpty =>
        Some(AwsAttrValue.builder().bs(v.map(bytes => SdkBytes.fromByteArray(bytes.toArray)).toList.asJava).build())
      case AttributeValue.StringSet(v) if v.nonEmpty => Some(AwsAttrValue.builder().ss(v.asJava).build())
      case AttributeValue.NumberSet(v) if v.nonEmpty =>
        Some(AwsAttrValue.builder().ns(v.map(_.toString).asJava).build())
      case l: AttributeValue.List                    => Some(toAwsList(l))
      case m: AttributeValue.Map                     => Some(toAwsMap(m))
      case _                                         => None // empty sets
    }

  // These run for every nested value sent, so they fill Java collections directly.
  private def toAwsList(list: AttributeValue.List): AwsAttrValue = {
    val out = new java.util.ArrayList[AwsAttrValue]
    val it  = list.value.iterator
    while (it.hasNext)
      toAwsAttrValue(it.next()) match {
        case Some(value) => out.add(value)
        case None        => ()
      }
    AwsAttrValue.builder().l(out).build()
  }

  private def toAwsMap(map: AttributeValue.Map): AwsAttrValue = {
    val out = new JHashMap[String, AwsAttrValue]
    // The keys are AttributeValue.String: .value gives the Predef.String one.
    map.value.foreachEntry { (k, v) =>
      toAwsAttrValue(v) match {
        case Some(value) => out.put(k.value, value)
        case None        => ()
      }
    }
    AwsAttrValue.builder().m(out).build()
  }

  // AttributeValue: AWS → domain
  def fromAwsAttrValue(av: AwsAttrValue): Option[AttributeValue] =
    if (av.s != null) Some(AttributeValue.String(av.s))
    else if (av.n != null) Some(AttributeValue.Number(BigDecimal(av.n)))
    else if (av.bool != null) Some(AttributeValue.Bool(av.bool))
    else if (av.nul != null && av.nul) Some(AttributeValue.Null)
    else if (av.b != null) Some(AttributeValue.Binary(av.b.asByteArray))
    else if (av.hasBs)
      Some(
        AttributeValue.BinarySet(
          av.bs.asScala.map(b => scala.collection.immutable.ArraySeq.unsafeWrapArray(b.asByteArray))
        )
      )
    else if (av.hasSs) Some(AttributeValue.StringSet(av.ss.asScala.toSet))
    else if (av.hasNs) Some(AttributeValue.NumberSet(av.ns.asScala.map(BigDecimal(_)).toSet))
    else if (av.hasL) Some(fromAwsList(av.l))
    else if (av.hasM)
      // Keys come as Predef.String; wrap in AttributeValue.String for the Map key type
      Some(
        AttributeValue.Map(
          av.m.asScala.flatMap { case (k, v) => fromAwsAttrValue(v).map(AttributeValue.String(k) -> _) }.toMap
        )
      )
    else None

  // An immutable Seq, so a decoded list equals one built with a Chunk or an ArraySeq both ways round: Chunk's equals
  // accepts only an immutable Seq, so a mutable Buffer here would equal a Chunk-built list in one direction only.
  private def fromAwsList(values: java.util.List[AwsAttrValue]): AttributeValue.List = {
    val out = new Array[AttributeValue](values.size)
    var n   = 0
    val it  = values.iterator
    while (it.hasNext)
      fromAwsAttrValue(it.next()) match {
        case Some(v) => out(n) = v; n += 1
        case None    => ()
      }
    AttributeValue.List(
      scala.collection.immutable.ArraySeq.unsafeWrapArray(if (n == out.length) out else java.util.Arrays.copyOf(out, n))
    )
  }

  // AttrMap ↔ AWS item map (Predef.String keys)
  def toAwsItem(attrMap: AttrMap): JMap[String, AwsAttrValue] = {
    val result = new JHashMap[String, AwsAttrValue](attrMap.map.size)
    attrMap.foreachEntry((k, v) => toAwsAttrValue(v).foreach(result.put(k, _)))
    result
  }

  def fromAwsItem(m: JMap[String, AwsAttrValue]): Item = {
    val jm = new JHashMap[String, AttributeValue](m.size)
    val it = m.entrySet().iterator()
    while (it.hasNext) {
      val e = it.next()
      fromAwsAttrValue(e.getValue).foreach(jm.put(e.getKey, _))
    }
    AttrMap.fromJavaMap(jm)
  }

  // GetItem
  def toGetItemRequest(getItem: DynamoDBQuery.GetItem): GetItemRequest = {
    val (aliasMap, projections: List[String]) =
      AliasMapRender.forEach(getItem.projections.toList).execute
    val names                                 = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
      alias -> segment
    }.toMap
    val b                                     = GetItemRequest
      .builder()
      .tableName(getItem.tableName)
      .key(toAwsItem(getItem.key))
      .consistentRead(getItem.consistency == ConsistencyMode.Strong)
    if (projections.nonEmpty) b.projectionExpression(projections.mkString(", "))
    if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
    b.returnConsumedCapacity(toAwsReturnConsumedCapacity(getItem.capacity))
    b.build()
  }

  def fromGetItemResponse(r: GetItemResponse): Option[Item] =
    if (r.hasItem && !r.item.isEmpty) Some(fromAwsItem(r.item)) else None

  // Renders a ConditionExpression (or FilterExpression, which is the same type) to the
  // triple that AWS SDK request builders expect: expression string, attribute name aliases,
  // attribute value aliases.  Either map may be empty (e.g. attribute_exists has no value).
  private def renderExpression(
    ce: ConditionExpression[_]
  ): (String, Map[String, String], Map[String, AwsAttrValue]) = {
    val (aliasMap, exprStr) = ce.render.execute
    val names               = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
      alias -> segment
    }.toMap
    val values              = aliasMap.map.iterator.collect { case (AliasMap.AttributeValueKey(av), alias) =>
      toAwsAttrValue(av).map(alias -> _)
    }.flatten.toMap
    (exprStr, names, values)
  }

  // PutItem
  def toPutItemRequest(q: DynamoDBQuery.PutItem): PutItemRequest = {
    val b = PutItemRequest
      .builder()
      .tableName(q.tableName)
      .item(toAwsItem(q.item))
    q.conditionExpression.foreach { ce =>
      val (exprStr, names, values) = renderExpression(ce)
      b.conditionExpression(exprStr)
      if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
      if (values.nonEmpty) b.expressionAttributeValues(values.asJava)
    }
    b.returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
    b.returnValues(toAwsReturnValue(q.returnValues))
    b.returnItemCollectionMetrics(toAwsReturnItemCollectionMetrics(q.itemMetrics))
    q.returnValuesOnConditionCheckFailure.foreach(rv =>
      b.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
    )
    b.build()
  }

  def fromPutItemResponse(r: PutItemResponse): Option[Item] =
    if (r.hasAttributes && !r.attributes.isEmpty) Some(fromAwsItem(r.attributes)) else None

  // UpdateItem
  def toUpdateItemRequest(q: DynamoDBQuery.UpdateItem): UpdateItemRequest = {
    val composed                            = for {
      updateStr <- q.updateExpression.render
      condStr   <- AliasMapRender.collectAll(q.conditionExpression.map(_.render))
    } yield (updateStr, condStr)
    val (aliasMap, (updateStr, condStrOpt)) = composed.execute
    val names                               = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
      alias -> segment
    }.toMap
    val values                              = aliasMap.map.iterator.collect { case (AliasMap.AttributeValueKey(av), alias) =>
      toAwsAttrValue(av).map(alias -> _)
    }.flatten.toMap
    val b                                   = UpdateItemRequest
      .builder()
      .tableName(q.tableName)
      .key(toAwsItem(q.key))
      .updateExpression(updateStr)
    condStrOpt.foreach(b.conditionExpression(_))
    if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
    if (values.nonEmpty) b.expressionAttributeValues(values.asJava)
    b.returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
    b.returnValues(toAwsReturnValue(q.returnValues))
    b.returnItemCollectionMetrics(toAwsReturnItemCollectionMetrics(q.itemMetrics))
    q.returnValuesOnConditionCheckFailure.foreach(rv =>
      b.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
    )
    b.build()
  }

  def fromUpdateItemResponse(r: UpdateItemResponse): Option[Item] =
    if (r.hasAttributes && !r.attributes.isEmpty) Some(fromAwsItem(r.attributes)) else None

  // DeleteItem
  def toDeleteItemRequest(q: DynamoDBQuery.DeleteItem): DeleteItemRequest = {
    val b = DeleteItemRequest
      .builder()
      .tableName(q.tableName)
      .key(toAwsItem(q.key))
    q.conditionExpression.foreach { ce =>
      val (exprStr, names, values) = renderExpression(ce)
      b.conditionExpression(exprStr)
      if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
      if (values.nonEmpty) b.expressionAttributeValues(values.asJava)
    }
    b.returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
    b.returnValues(toAwsReturnValue(q.returnValues))
    b.returnItemCollectionMetrics(toAwsReturnItemCollectionMetrics(q.itemMetrics))
    q.returnValuesOnConditionCheckFailure.foreach(rv =>
      b.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
    )
    b.build()
  }

  def fromDeleteItemResponse(r: DeleteItemResponse): Option[Item] =
    if (r.hasAttributes && !r.attributes.isEmpty) Some(fromAwsItem(r.attributes)) else None

  // Query
  def toQueryRequest(q: DynamoDBQuery.Query): QueryRequest = {
    val b                                               = QueryRequest
      .builder()
      .tableName(q.tableName)
      .consistentRead(q.consistency == ConsistencyMode.Strong)
      .scanIndexForward(q.ascending)
      .limit(q.limit)
    q.indexName.foreach(b.indexName(_))
    q.exclusiveStartKey.foreach(lek => b.exclusiveStartKey(toAwsItem(lek)))
    val composed                                        = for {
      keyStr    <- AliasMapRender.collectAll(q.keyConditionExpr.map(_.render))
      filterStr <- AliasMapRender.collectAll(q.filterExpression.map(_.render))
      projStrs  <- AliasMapRender.forEach(q.projections)
    } yield (keyStr, filterStr, projStrs)
    val (aliasMap, (keyStrOpt, filterStrOpt, projStrs)) = composed.execute
    val names                                           = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
      alias -> segment
    }.toMap
    val values                                          = aliasMap.map.iterator.collect { case (AliasMap.AttributeValueKey(av), alias) =>
      toAwsAttrValue(av).map(alias -> _)
    }.flatten.toMap
    keyStrOpt.foreach(b.keyConditionExpression(_))
    filterStrOpt.foreach(b.filterExpression(_))
    if (projStrs.nonEmpty) b.projectionExpression(projStrs.mkString(", "))
    if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
    if (values.nonEmpty) b.expressionAttributeValues(values.asJava)
    b.returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
    q.select.foreach(s => b.select(toAwsSelect(s)))
    b.build()
  }

  // Scan — shared request shape for Scan
  private def baseScanRequest(
    tableName: String,
    indexName: Option[String],
    consistency: ConsistencyMode,
    limit: Option[Int],
    exclusiveStartKey: LastEvaluatedKey
  ): ScanRequest.Builder = {
    val b = ScanRequest
      .builder()
      .tableName(tableName)
      .consistentRead(consistency == ConsistencyMode.Strong)
    indexName.foreach(b.indexName(_))
    limit.foreach(l => b.limit(l))
    exclusiveStartKey.foreach(lek => b.exclusiveStartKey(toAwsItem(lek)))
    b
  }

  def toScanRequest(q: DynamoDBQuery.Scan): ScanRequest = {
    val b = baseScanRequest(q.tableName, q.indexName, q.consistency, Some(q.limit), q.exclusiveStartKey)
    q.filterExpression.foreach { fe =>
      val (exprStr, names, values) = renderExpression(fe)
      b.filterExpression(exprStr)
      if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
      if (values.nonEmpty) b.expressionAttributeValues(values.asJava)
    }
    b.returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
    q.select.foreach(s => b.select(toAwsSelect(s)))
    if (q.totalSegments > 1) {
      b.segment(q.segment)
      b.totalSegments(q.totalSegments)
    }
    b.build()
  }

  def fromScanResponse(r: ScanResponse): Page[Item] = {
    val items = if (r.hasItems) Chunk.fromIterable(r.items.asScala.map(fromAwsItem)) else Chunk.empty[Item]
    val lek   =
      if (r.hasLastEvaluatedKey && !r.lastEvaluatedKey.isEmpty)
        Some(fromAwsItem(r.lastEvaluatedKey))
      else None
    Page(items, lek, r.count, r.scannedCount)
  }

  def fromQueryResponse(r: QueryResponse): Page[Item] = {
    val items = if (r.hasItems) Chunk.fromIterable(r.items.asScala.map(fromAwsItem)) else Chunk.empty[Item]
    val lek   =
      if (r.hasLastEvaluatedKey && !r.lastEvaluatedKey.isEmpty)
        Some(fromAwsItem(r.lastEvaluatedKey))
      else None
    Page(items, lek, r.count, r.scannedCount)
  }

  // CreateTable helpers
  private def toScalarAttributeType(pvt: PrimitiveValueType): ScalarAttributeType =
    pvt match {
      case AttributeValueType.Binary => ScalarAttributeType.B
      case AttributeValueType.Number => ScalarAttributeType.N
      case AttributeValueType.String => ScalarAttributeType.S
    }

  private def toKeySchemaElements(ks: KeySchema): java.util.List[KeySchemaElement] = {
    val hash = KeySchemaElement.builder().attributeName(ks.hashKey).keyType(KeyType.HASH).build()
    ks.sortKey match {
      case None     => List(hash).asJava
      case Some(sk) => List(hash, KeySchemaElement.builder().attributeName(sk).keyType(KeyType.RANGE).build()).asJava
    }
  }

  private def toAwsProjection(pt: ProjectionType): AwsProjection =
    pt match {
      case ProjectionType.KeysOnly       =>
        AwsProjection.builder().projectionType(AwsProjectionType.KEYS_ONLY).build()
      case ProjectionType.All            =>
        AwsProjection.builder().projectionType(AwsProjectionType.ALL).build()
      case ProjectionType.Include(attrs) =>
        AwsProjection
          .builder()
          .projectionType(AwsProjectionType.INCLUDE)
          .nonKeyAttributes(attrs.toList.asJava)
          .build()
    }

  private def toAwsGsi(gsi: GlobalSecondaryIndex): AwsGlobalSecondaryIndex = {
    val b = AwsGlobalSecondaryIndex
      .builder()
      .indexName(gsi.indexName)
      .keySchema(toKeySchemaElements(gsi.keySchema))
      .projection(toAwsProjection(gsi.projection))
    gsi.provisionedThroughput.foreach(pt =>
      b.provisionedThroughput(
        AwsProvisionedThroughput
          .builder()
          .readCapacityUnits(pt.readCapacityUnit)
          .writeCapacityUnits(pt.writeCapacityUnit)
          .build()
      )
    )
    b.build()
  }

  private def toAwsLsi(lsi: LocalSecondaryIndex): AwsLocalSecondaryIndex =
    AwsLocalSecondaryIndex
      .builder()
      .indexName(lsi.indexName)
      .keySchema(toKeySchemaElements(lsi.keySchema))
      .projection(toAwsProjection(lsi.projection))
      .build()

  private def toAwsSse(sse: SSESpecification): AwsSseSpecification = {
    val b       = AwsSseSpecification.builder().enabled(sse.enable)
    sse.kmsMasterKeyId.foreach(b.kmsMasterKeyId(_))
    val sseType = sse.sseType match {
      case SSESpecification.AES256 => AwsSseType.AES256
      case SSESpecification.KMS    => AwsSseType.KMS
    }
    b.sseType(sseType).build()
  }

  def toCreateTableRequest(q: DynamoDBQuery.CreateTable): CreateTableRequest = {
    val b = CreateTableRequest
      .builder()
      .tableName(q.tableName)
      .keySchema(toKeySchemaElements(q.keySchema))
      .attributeDefinitions(
        q.attributeDefinitions
          .map(ad =>
            AwsAttributeDefinition
              .builder()
              .attributeName(ad.name)
              .attributeType(toScalarAttributeType(ad.attributeType))
              .build()
          )
          .toList
          .asJava
      )
    q.billingMode match {
      case BillingMode.PayPerRequest   =>
        b.billingMode(AwsBillingMode.PAY_PER_REQUEST)
      case BillingMode.Provisioned(pt) =>
        b.billingMode(AwsBillingMode.PROVISIONED)
          .provisionedThroughput(
            AwsProvisionedThroughput
              .builder()
              .readCapacityUnits(pt.readCapacityUnit)
              .writeCapacityUnits(pt.writeCapacityUnit)
              .build()
          )
    }
    if (q.globalSecondaryIndexes.nonEmpty)
      b.globalSecondaryIndexes(q.globalSecondaryIndexes.map(toAwsGsi).toList.asJava)
    if (q.localSecondaryIndexes.nonEmpty)
      b.localSecondaryIndexes(q.localSecondaryIndexes.map(toAwsLsi).toList.asJava)
    q.sseSpecification.foreach(sse => b.sseSpecification(toAwsSse(sse)))
    if (q.tags.nonEmpty)
      b.tags(q.tags.map { case (k, v) => Tag.builder().key(k).value(v).build() }.toList.asJava)
    b.build()
  }

  def toDeleteTableRequest(q: DynamoDBQuery.DeleteTable): DeleteTableRequest =
    DeleteTableRequest.builder().tableName(q.tableName).build()

  def toDescribeTableRequest(q: DynamoDBQuery.DescribeTable): DescribeTableRequest =
    DescribeTableRequest.builder().tableName(q.tableName).build()

  private def toAwsReturnConsumedCapacity(c: ReturnConsumedCapacity): AwsReturnConsumedCapacity =
    c match {
      case ReturnConsumedCapacity.Indexes => AwsReturnConsumedCapacity.INDEXES
      case ReturnConsumedCapacity.Total   => AwsReturnConsumedCapacity.TOTAL
      case ReturnConsumedCapacity.None    => AwsReturnConsumedCapacity.NONE
    }

  private def toAwsReturnValue(rv: ReturnValues): AwsReturnValue =
    rv match {
      case ReturnValues.None       => AwsReturnValue.NONE
      case ReturnValues.AllOld     => AwsReturnValue.ALL_OLD
      case ReturnValues.UpdatedOld => AwsReturnValue.UPDATED_OLD
      case ReturnValues.AllNew     => AwsReturnValue.ALL_NEW
      case ReturnValues.UpdatedNew => AwsReturnValue.UPDATED_NEW
    }

  private def toAwsReturnItemCollectionMetrics(m: ReturnItemCollectionMetrics): AwsReturnItemCollectionMetrics =
    m match {
      case ReturnItemCollectionMetrics.None => AwsReturnItemCollectionMetrics.NONE
      case ReturnItemCollectionMetrics.Size => AwsReturnItemCollectionMetrics.SIZE
    }

  private def toAwsSelect(s: Select): AwsSelect =
    s match {
      case Select.AllAttributes          => AwsSelect.ALL_ATTRIBUTES
      case Select.AllProjectedAttributes => AwsSelect.ALL_PROJECTED_ATTRIBUTES
      case Select.SpecificAttributes     => AwsSelect.SPECIFIC_ATTRIBUTES
      case Select.Count                  => AwsSelect.COUNT
    }

  private def fromAwsCapacity(c: AwsCapacity): zio.dynamodb.Capacity =
    zio.dynamodb.Capacity(
      readCapacityUnits = Option(c.readCapacityUnits(): java.lang.Double).map(_.doubleValue()),
      writeCapacityUnits = Option(c.writeCapacityUnits(): java.lang.Double).map(_.doubleValue()),
      capacityUnits = Option(c.capacityUnits(): java.lang.Double).map(_.doubleValue())
    )

  /**
   * Converts an AWS SDK [[AwsConsumedCapacity]] to the library's [[ConsumedCapacity]],
   *  including per-LSI and per-GSI breakdowns keyed by index name.
   */
  private[dynamodb] def fromAwsConsumedCapacity(c: AwsConsumedCapacity): zio.dynamodb.ConsumedCapacity =
    zio.dynamodb.ConsumedCapacity(
      tableName = Option(c.tableName()),
      readCapacityUnits = Option(c.readCapacityUnits(): java.lang.Double).map(_.doubleValue()),
      writeCapacityUnits = Option(c.writeCapacityUnits(): java.lang.Double).map(_.doubleValue()),
      localSecondaryIndexes =
        if (c.hasLocalSecondaryIndexes)
          c.localSecondaryIndexes.asScala.map { case (k, v) => k -> fromAwsCapacity(v) }.toMap
        else Map.empty,
      globalSecondaryIndexes =
        if (c.hasGlobalSecondaryIndexes)
          c.globalSecondaryIndexes.asScala.map { case (k, v) => k -> fromAwsCapacity(v) }.toMap
        else Map.empty
    )

  /** Converts an AWS SDK [[AwsItemCollectionMetrics]] to the library's [[ItemCollectionMetrics]]. */
  private[dynamodb] def fromAwsItemCollectionMetrics(
    m: AwsItemCollectionMetrics
  ): zio.dynamodb.ItemCollectionMetrics = {
    val sizes = if (m.hasSizeEstimateRangeGB) m.sizeEstimateRangeGB().asScala.toList else Nil
    zio.dynamodb.ItemCollectionMetrics(
      itemCollectionKey = if (m.hasItemCollectionKey) Some(fromAwsItem(m.itemCollectionKey())) else None,
      sizeEstimateRangeGB = (
        sizes.headOption.map(_.doubleValue()).getOrElse(0.0),
        sizes.drop(1).headOption.map(_.doubleValue()).getOrElse(0.0)
      )
    )
  }

  def toBatchWriteItemRequest(q: DynamoDBQuery.BatchWriteItem): BatchWriteItemRequest = {
    val requestItems = q.requestItems.iterator.map { case (tableName, writes) =>
      tableName -> writes.toList.map {
        case Batch.Put(item)   =>
          WriteRequest
            .builder()
            .putRequest(PutRequest.builder().item(toAwsItem(item)).build())
            .build()
        case Batch.Delete(key) =>
          WriteRequest
            .builder()
            .deleteRequest(DeleteRequest.builder().key(toAwsItem(key)).build())
            .build()
      }.asJava
    }.toMap.asJava
    BatchWriteItemRequest
      .builder()
      .requestItems(requestItems)
      .returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
      .returnItemCollectionMetrics(toAwsReturnItemCollectionMetrics(q.itemMetrics))
      .build()
  }

  def fromBatchWriteItemResponse(r: BatchWriteItemResponse): DynamoDBQuery.BatchWriteItem.Response = {
    val unprocessed =
      if (!r.hasUnprocessedItems || r.unprocessedItems.isEmpty)
        None
      else
        Some(
          r.unprocessedItems.asScala.map { case (tableName, writeRequests) =>
            tableName -> Chunk.fromIterable(writeRequests.asScala.flatMap { wr =>
              if (wr.putRequest != null)
                Some(Batch.Put(fromAwsItem(wr.putRequest.item)))
              else if (wr.deleteRequest != null)
                Some(Batch.Delete(fromAwsItem(wr.deleteRequest.key)))
              else None
            })
          }.toMap
        )
    DynamoDBQuery.BatchWriteItem.Response(unprocessed)
  }

  def toBatchGetItemRequest(q: DynamoDBQuery.BatchGetItem): BatchGetItemRequest = {
    val requestItems = q.requestItems.map { case (tableName, tableGet) =>
      val keys = tableGet.keys.map(key => toAwsItem(key)).asJava
      val b    = KeysAndAttributes.builder().keys(keys)
      if (tableGet.projections.nonEmpty) {
        val (aliasMap, projections) = AliasMapRender.forEach(tableGet.projections.toList).execute
        val names                   = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
          alias -> segment
        }.toMap
        b.projectionExpression(projections.mkString(", "))
        if (names.nonEmpty) b.expressionAttributeNames(names.asJava)
      }
      if (tableGet.consistency == ConsistencyMode.Strong) b.consistentRead(true)
      tableName -> b.build()
    }.asJava
    BatchGetItemRequest
      .builder()
      .requestItems(requestItems)
      .returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
      .build()
  }

  def fromBatchGetItemResponse(r: BatchGetItemResponse): DynamoDBQuery.BatchGetItem.Response = {
    import scala.collection.immutable.{ Map => ScalaMap }
    val responses: ScalaMap[String, Chunk[Item]]          =
      if (!r.hasResponses || r.responses.isEmpty)
        ScalaMap.empty
      else
        r.responses.asScala.map { case (tableName, items) =>
          tableName -> Chunk.fromIterable(items.asScala.map(fromAwsItem))
        }.toMap
    val unprocessedKeys: ScalaMap[String, Batch.TableGet] =
      if (!r.hasUnprocessedKeys || r.unprocessedKeys.isEmpty)
        ScalaMap.empty
      else
        r.unprocessedKeys.asScala.map { case (tableName, keysAndAttrs) =>
          val keys = Chunk.fromIterable(keysAndAttrs.keys.asScala.map(fromAwsItem))
          tableName -> Batch.TableGet(keys, Chunk.empty)
        }.toMap
    DynamoDBQuery.BatchGetItem.Response(responses, unprocessedKeys)
  }

  private def fromTableStatus(ts: AwsTableStatus): DynamoDBQuery.TableStatus =
    ts match {
      case AwsTableStatus.CREATING                            => DynamoDBQuery.TableStatus.Creating
      case AwsTableStatus.UPDATING                            => DynamoDBQuery.TableStatus.Updating
      case AwsTableStatus.DELETING                            => DynamoDBQuery.TableStatus.Deleting
      case AwsTableStatus.ACTIVE                              => DynamoDBQuery.TableStatus.Active
      case AwsTableStatus.INACCESSIBLE_ENCRYPTION_CREDENTIALS =>
        DynamoDBQuery.TableStatus.InaccessibleEncryptionCredentials
      case AwsTableStatus.ARCHIVING                           => DynamoDBQuery.TableStatus.Archiving
      case AwsTableStatus.ARCHIVED                            => DynamoDBQuery.TableStatus.Archived
      case _                                                  => DynamoDBQuery.TableStatus.unknownToSdkVersion
    }

  def fromDescribeTableResponse(r: AwsDescribeTableResponse): DynamoDBQuery.DescribeTableResponse = {
    val desc = r.table()
    DynamoDBQuery.DescribeTableResponse(
      tableArn = desc.tableArn,
      tableStatus = fromTableStatus(desc.tableStatus),
      tableSizeBytes = desc.tableSizeBytes,
      itemCount = desc.itemCount
    )
  }

  // TransactGetItems
  def toTransactGetItemsRequest(q: DynamoDBQuery.TransactGetItems): TransactGetItemsRequest = {
    val transactItems = q.getItems.map { gi =>
      val (aliasMap, projections) = AliasMapRender.forEach(gi.projections.toList).execute
      val names                   = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
        alias -> segment
      }.toMap
      val gb                      = AwsTransactGet
        .builder()
        .tableName(gi.tableName)
        .key(toAwsItem(gi.key))
      if (projections.nonEmpty) gb.projectionExpression(projections.mkString(", "))
      if (names.nonEmpty) gb.expressionAttributeNames(names.asJava)
      TransactGetItem.builder().get(gb.build()).build()
    }.toList.asJava
    TransactGetItemsRequest
      .builder()
      .transactItems(transactItems)
      .returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
      .build()
  }

  def fromTransactGetItemsResponse(r: TransactGetItemsResponse): Chunk[Option[Item]] =
    if (r.hasResponses)
      Chunk.fromIterable(r.responses.asScala.map { ir =>
        if (ir.hasItem && !ir.item.isEmpty) Some(fromAwsItem(ir.item)) else None
      })
    else Chunk.empty

  // TransactWriteItems
  private def toAwsReturnValuesOnConditionCheckFailure(
    rv: ReturnValuesOnConditionCheckFailure
  ): AwsReturnValuesOnConditionCheckFailure =
    rv match {
      case ReturnValuesOnConditionCheckFailure.None   => AwsReturnValuesOnConditionCheckFailure.NONE
      case ReturnValuesOnConditionCheckFailure.AllOld => AwsReturnValuesOnConditionCheckFailure.ALL_OLD
    }

  private def toAwsTransactWriteItem(wi: DynamoDBQuery[Any, Any]): AwsTransactWriteItem =
    wi match {
      case p: DynamoDBQuery.PutItem =>
        val pb = AwsTransactPut
          .builder()
          .tableName(p.tableName)
          .item(toAwsItem(p.item))
        p.conditionExpression.foreach { ce =>
          val (exprStr, names, values) = renderExpression(ce)
          pb.conditionExpression(exprStr)
          if (names.nonEmpty) pb.expressionAttributeNames(names.asJava)
          if (values.nonEmpty) pb.expressionAttributeValues(values.asJava)
        }
        p.returnValuesOnConditionCheckFailure.foreach(rv =>
          pb.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
        )
        AwsTransactWriteItem.builder().put(pb.build()).build()

      case u: DynamoDBQuery.UpdateItem =>
        val composed                            = for {
          updateStr <- u.updateExpression.render
          condStr   <- AliasMapRender.collectAll(u.conditionExpression.map(_.render))
        } yield (updateStr, condStr)
        val (aliasMap, (updateStr, condStrOpt)) = composed.execute
        val names                               = aliasMap.map.iterator.collect { case (AliasMap.PathSegment(_, segment), alias) =>
          alias -> segment
        }.toMap
        val values                              = aliasMap.map.iterator.collect { case (AliasMap.AttributeValueKey(av), alias) =>
          toAwsAttrValue(av).map(alias -> _)
        }.flatten.toMap
        val ub                                  = AwsTransactUpdate
          .builder()
          .tableName(u.tableName)
          .key(toAwsItem(u.key))
          .updateExpression(updateStr)
        condStrOpt.foreach(ub.conditionExpression(_))
        if (names.nonEmpty) ub.expressionAttributeNames(names.asJava)
        if (values.nonEmpty) ub.expressionAttributeValues(values.asJava)
        u.returnValuesOnConditionCheckFailure.foreach(rv =>
          ub.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
        )
        AwsTransactWriteItem.builder().update(ub.build()).build()

      case d: DynamoDBQuery.DeleteItem =>
        val db = AwsTransactDelete
          .builder()
          .tableName(d.tableName)
          .key(toAwsItem(d.key))
        d.conditionExpression.foreach { ce =>
          val (exprStr, names, values) = renderExpression(ce)
          db.conditionExpression(exprStr)
          if (names.nonEmpty) db.expressionAttributeNames(names.asJava)
          if (values.nonEmpty) db.expressionAttributeValues(values.asJava)
        }
        d.returnValuesOnConditionCheckFailure.foreach(rv =>
          db.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
        )
        AwsTransactWriteItem.builder().delete(db.build()).build()

      case c: DynamoDBQuery.ConditionCheck =>
        val (exprStr, names, values) = renderExpression(c.conditionExpression)
        val cb                       = AwsConditionCheck
          .builder()
          .tableName(c.tableName)
          .key(toAwsItem(c.key))
          .conditionExpression(exprStr)
        if (names.nonEmpty) cb.expressionAttributeNames(names.asJava)
        if (values.nonEmpty) cb.expressionAttributeValues(values.asJava)
        c.returnValuesOnConditionCheckFailure.foreach(rv =>
          cb.returnValuesOnConditionCheckFailure(toAwsReturnValuesOnConditionCheckFailure(rv))
        )
        AwsTransactWriteItem.builder().conditionCheck(cb.build()).build()

      case other =>
        throw new IllegalStateException(
          s"library bug: ${other.getClass.getSimpleName} reached a transaction write after item validation"
        )
    }

  def toTransactWriteItemsRequest(q: DynamoDBQuery.TransactWriteItems): TransactWriteItemsRequest = {
    val b = TransactWriteItemsRequest
      .builder()
      .transactItems(q.writeItems.map(toAwsTransactWriteItem).toList.asJava)
      .returnConsumedCapacity(toAwsReturnConsumedCapacity(q.capacity))
      .returnItemCollectionMetrics(toAwsReturnItemCollectionMetrics(q.itemMetrics))
    q.clientRequestToken.foreach(b.clientRequestToken(_))
    b.build()
  }

  // The SDK exception (request id, status code, raw details) is kept as getCause rather than as a
  // field, so the translated error's equality and pattern matching stay on the library's own data.
  private def withCause[E <: DynamoDBError](error: E, cause: Throwable): E = {
    error.initCause(cause)
    error
  }

  def fromConditionalCheckFailedException(e: ConditionalCheckFailedException): DynamoDBError.ConditionFailed =
    withCause(
      DynamoDBError.ConditionFailed(
        Option(e.getMessage).getOrElse("The conditional request failed"),
        if (e.hasItem && !e.item.isEmpty) Some(fromAwsItem(e.item)) else None
      ),
      e
    )

  def fromTransactionCanceledException(
    e: TransactionCanceledException
  ): DynamoDBError.TransactionCancelled = {
    val reasons = Chunk.fromIterable(e.cancellationReasons.asScala.map { r =>
      DynamoDBError.CancellationReason(
        // AWS sends the literal "None" for an action that didn't fail; some SDKs surface it as null.
        code = Option(r.code).fold[DynamoDBError.CancellationCode](DynamoDBError.CancellationCode.NoError)(
          DynamoDBError.CancellationCode.fromString
        ),
        message = Option(r.message),
        item = if (r.hasItem && !r.item.isEmpty) Some(fromAwsItem(r.item)) else None
      )
    })
    withCause(DynamoDBError.TransactionCancelled(reasons), e)
  }
}

// -- Shared AWS interpreter ----------------------------------------------

/**
 * Fills in `AbstractInterpreter`'s per-operation `runXxx` methods, translating the ADT to and from
 * AWS SDK request / response types and using `client` to make the actual call. Concrete interpreters (`ZioInterpreter`, `CEInterpreter`, `FutureInterpreter`) extend
 * this and only need to supply an [[AwsDynamoDB]]`[F]` client plus their effect type's
 * `pure`/`flatMap`/`product`/... primitives — everything AWS-request-shaped is shared here.
 */
abstract class AwsInterpreter[F[_]](client: AwsDynamoDB[F]) extends AbstractInterpreter[F] {

  private val retryableStatusCodes: Set[Int] = Set(500, 502, 503, 504)

  /**
   * Classifies retryability from the AWS SDK's own exception types instead of
   * [[RetryPolicy.isRetryable]]'s message-substring check.
   * `AwsServiceException#isThrottlingException` already recognizes DynamoDB's throttling error
   * codes (`ProvisionedThroughputExceededException`, `ThrottlingException`,
   * `RequestLimitExceeded`, ...) from the service's own structured response rather than the
   * exception message text; a 5xx status code covers transient server-side failures
   * (`ServiceUnavailable` and siblings). A clock-skew error (`isClockSkewException`: a request signed with a
   * client clock too far from DynamoDB's) is retried too: the SDK corrects the client's clock offset on the failed
   * attempt, so the retry is signed with the corrected time.
   *
   * A client-side failure (`SdkClientException`) is retried as the SDK's own retry would: only when it, or something
   * in its cause chain, is an I/O failure or an attempt timeout (`RetryableException`, `IOException`,
   * `UncheckedIOException`, `ApiCallAttemptTimeoutException`). So a connection reset or read timeout is retried, but
   * not a saturated connection pool or a credentials or configuration error with no I/O cause. Stricter than the SDK:
   * a failure is never retried if `NonRetryableException`, the caller's whole-call timeout (`ApiCallTimeoutException`)
   * or an interrupt (`AbortedException`, `ClosedByInterruptException`, a plain `InterruptedIOException`) appears
   * anywhere in its cause chain, even alongside an I/O failure. Anything that's neither an `AwsServiceException` nor an
   * `SdkClientException` falls back to the message-substring default.
   */
  override protected def isRetryable: Throwable => Boolean = {
    case e: AwsServiceException =>
      e.isThrottlingException || e.isClockSkewException || retryableStatusCodes.contains(e.statusCode())
    case e: SdkClientException  => AwsInterpreter.transientCause(e)
    case t                      => RetryPolicy.isRetryable(t)
  }

  /**
   * [[RetryQuota]] cost, classified the same way as `isRetryable` above — the SDK's own
   * `AwsServiceException#isThrottlingException`, not message-substrings, for anything that is
   * an `AwsServiceException`. Falls back to [[RetryPolicy.retryCost]] for anything that isn't.
   */
  override protected def retryCost: Throwable => Int = {
    case e: AwsServiceException => if (e.isThrottlingException) 5 else 14
    case t                      => RetryPolicy.retryCost(t)
  }

  protected def runGetItem(q: DynamoDBQuery.GetItem): F[Option[Item]] =
    map(client.getItem(AwsCodecs.toGetItemRequest(q)))(AwsCodecs.fromGetItemResponse)

  protected def runPutItem(q: DynamoDBQuery.PutItem): F[Option[Item]] =
    translateConditionFailure(q.conditionExpression.isDefined)(
      map(client.putItem(AwsCodecs.toPutItemRequest(q)))(AwsCodecs.fromPutItemResponse)
    )

  protected def runUpdateItem(q: DynamoDBQuery.UpdateItem): F[Option[Item]] =
    translateConditionFailure(q.conditionExpression.isDefined)(
      map(client.updateItem(AwsCodecs.toUpdateItemRequest(q)))(AwsCodecs.fromUpdateItemResponse)
    )

  protected def runDeleteItem(q: DynamoDBQuery.DeleteItem): F[Option[Item]] =
    translateConditionFailure(q.conditionExpression.isDefined)(
      map(client.deleteItem(AwsCodecs.toDeleteItemRequest(q)))(AwsCodecs.fromDeleteItemResponse)
    )

  // Only a write with a condition can fail its condition, so an unconditional write skips the
  // attempt and pays nothing extra. Every other failure is re-raised unchanged.
  private def translateConditionFailure[A](hasCondition: Boolean)(fa: F[A]): F[A] =
    if (!hasCondition) fa
    else
      flatMap(attempt(fa)) {
        case Right(a)                                 => pure(a)
        case Left(e: ConditionalCheckFailedException) => fail(AwsCodecs.fromConditionalCheckFailedException(e))
        case Left(t)                                  => raiseError(t)
      }

  protected def runQuery(q: DynamoDBQuery.Query): F[Page[Item]] =
    map(client.query(AwsCodecs.toQueryRequest(q)))(AwsCodecs.fromQueryResponse)

  protected def runScan(q: DynamoDBQuery.Scan): F[Page[Item]] =
    map(client.scan(AwsCodecs.toScanRequest(q)))(AwsCodecs.fromScanResponse)

  protected def runCreateTable(q: DynamoDBQuery.CreateTable): F[Unit] =
    map(client.createTable(AwsCodecs.toCreateTableRequest(q)))(_ => ())

  protected def runDeleteTable(q: DynamoDBQuery.DeleteTable): F[Unit] =
    map(client.deleteTable(AwsCodecs.toDeleteTableRequest(q)))(_ => ())

  protected def runDescribeTable(q: DynamoDBQuery.DescribeTable): F[DynamoDBQuery.DescribeTableResponse] =
    map(client.describeTable(AwsCodecs.toDescribeTableRequest(q)))(AwsCodecs.fromDescribeTableResponse)

  protected def runBatchGetItem(q: DynamoDBQuery.BatchGetItem): F[DynamoDBQuery.BatchGetItem.Response] =
    map(client.batchGetItem(AwsCodecs.toBatchGetItemRequest(q)))(AwsCodecs.fromBatchGetItemResponse)

  protected def runBatchWriteItem(q: DynamoDBQuery.BatchWriteItem): F[DynamoDBQuery.BatchWriteItem.Response] =
    map(client.batchWriteItem(AwsCodecs.toBatchWriteItemRequest(q)))(AwsCodecs.fromBatchWriteItemResponse)

  protected def runTransactGetItems(q: DynamoDBQuery.TransactGetItems): F[Chunk[Option[Item]]] =
    map(client.transactGetItems(AwsCodecs.toTransactGetItemsRequest(q)))(AwsCodecs.fromTransactGetItemsResponse)

  protected def runTransactWriteItems(q: DynamoDBQuery.TransactWriteItems): F[Unit] =
    flatMap(attempt(client.transactWriteItems(AwsCodecs.toTransactWriteItemsRequest(q)))) {
      case Right(_)                              => pure(())
      case Left(e: TransactionCanceledException) => fail(AwsCodecs.fromTransactionCanceledException(e))
      case Left(t)                               => raiseError(t)
    }
}

private[dynamodb] object AwsInterpreter {

  // The SDK's own retry treats a client-side failure as transient when it or any cause is one of these
  // (`SdkDefaultRetrySetting.RETRYABLE_EXCEPTIONS`). A failure marked not to retry, a whole-call timeout or an
  // interrupt anywhere in the chain wins, even when an I/O failure is in it too (an interrupted read surfaces as one).
  // `SocketTimeoutException` is an `InterruptedIOException` but a real read timeout, so only that exact class counts as
  // an interrupt. Walks the whole chain, stopping at a cause already seen so a cycle can't loop; only called after a
  // call has failed, so the set it allocates costs nothing on success.
  private[dynamodb] def transientCause(e: Throwable): Boolean =
    transientCause(
      e,
      java.util.Collections.newSetFromMap(new java.util.IdentityHashMap[Throwable, java.lang.Boolean]())
    )

  @scala.annotation.tailrec
  private def transientCause(t: Throwable, seen: java.util.Set[Throwable]): Boolean =
    (t ne null) && seen.add(t) && !neverRetried(t) && (t match {
      case _: RetryableException | _: IOException | _: UncheckedIOException | _: ApiCallAttemptTimeoutException =>
        !causedByNeverRetried(t.getCause, seen)
      case _                                                                                                    =>
        transientCause(t.getCause, seen)
    })

  private def neverRetried(t: Throwable): Boolean =
    t match {
      case _: NonRetryableException | _: ApiCallTimeoutException | _: AbortedException |
          _: ClosedByInterruptException =>
        true
      case _ =>
        t.getClass eq classOf[InterruptedIOException]
    }

  // The rest of the chain below a transient failure, checked for an interrupt or a timeout that caused it.
  @scala.annotation.tailrec
  private def causedByNeverRetried(t: Throwable, seen: java.util.Set[Throwable]): Boolean =
    (t ne null) && seen.add(t) && (neverRetried(t) || causedByNeverRetried(t.getCause, seen))
}
