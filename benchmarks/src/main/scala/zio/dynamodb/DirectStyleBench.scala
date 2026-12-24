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

import java.lang.reflect.{ InvocationHandler, Method, Proxy }
import java.util.concurrent.CompletableFuture
import scala.concurrent.{ Await, ExecutionContext }
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters._
import org.openjdk.jmh.annotations.{ Benchmark, Fork, Measurement, Warmup }
import software.amazon.awssdk.services.dynamodb.{ DynamoDbAsyncClient, DynamoDbClient }
import software.amazon.awssdk.services.dynamodb.model.{
  AttributeValue => AwsAttributeValue,
  GetItemRequest,
  GetItemResponse,
  PutItemRequest,
  PutItemResponse,
  UpdateItemRequest,
  UpdateItemResponse
}
import zio.dynamodb.ProjectionExpression.$

// Per-call cost of DirectInterpreter (blocking client) against FutureInterpreter (async client) and a raw SDK call
// (the floor: what a hand-written blocking call costs), all on stub clients that return canned responses, so only the
// library's layers are measured. Low-Level queries, built once; both interpreters on their defaults. Run on JDK 21+,
// which DirectInterpreter needs: on older JDKs its zipPar falls back to platform threads.
@Fork(value = 3)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
class DirectStyleBench extends BaseBenchmark {

  private val table = "people"

  private val cannedItem = Map(
    "id"   -> AwsAttributeValue.builder().s("1").build(),
    "name" -> AwsAttributeValue.builder().s("Ada").build(),
    "n"    -> AwsAttributeValue.builder().n("0").build()
  ).asJava

  private val getResponse    = GetItemResponse.builder().item(cannedItem).build()
  private val putResponse    = PutItemResponse.builder().build()
  private val updateResponse = UpdateItemResponse.builder().build()

  private def canned(name: String): AnyRef =
    name match {
      case "getItem"    => getResponse
      case "putItem"    => putResponse
      case "updateItem" => updateResponse
      case other        => throw new UnsupportedOperationException(s"stub: $other")
    }

  private val syncStub: DynamoDbClient = Proxy
    .newProxyInstance(
      classOf[DynamoDbClient].getClassLoader,
      Array(classOf[DynamoDbClient]),
      new InvocationHandler {
        def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
          method.getName match {
            case "serviceName" => "dynamodb"
            case "close"       => null
            case name          => canned(name)
          }
      }
    )
    .asInstanceOf[DynamoDbClient]

  private val asyncStub: DynamoDbAsyncClient = Proxy
    .newProxyInstance(
      classOf[DynamoDbAsyncClient].getClassLoader,
      Array(classOf[DynamoDbAsyncClient]),
      new InvocationHandler {
        def invoke(proxy: Any, method: Method, args: Array[AnyRef]): AnyRef =
          method.getName match {
            case "serviceName" => "dynamodb"
            case "close"       => null
            case name          => CompletableFuture.completedFuture(canned(name))
          }
      }
    )
    .asInstanceOf[DynamoDbAsyncClient]

  private val direct = DirectInterpreter.fromClient(syncStub)
  private val future = FutureInterpreter.fromAsyncClient(asyncStub)(ExecutionContext.global)

  private val key         = PrimaryKey("id" -> "1")
  private val getQuery    = DynamoDBQuery.getItem(table, key)
  private val putQuery    = DynamoDBQuery.putItem(table, Item("id" -> "1", "name" -> "Ada", "n" -> 0))
  private val updateQuery = DynamoDBQuery.updateItem(table, key)($("n").set(1)).where($("n") === 0)
  private val zipQuery    = getQuery.zipPar(DynamoDBQuery.getItem(table, PrimaryKey("id" -> "2")))

  private def await[A](f: scala.concurrent.Future[A]): A = Await.result(f, Duration.Inf)

  // -- get ------------------------------------------------------------------

  @Benchmark def directGet: Option[Item]                          = direct.run(getQuery)
  @Benchmark def futureGet: Option[Item]                          = await(future.run(getQuery))
  @Benchmark def rawGet: java.util.Map[String, AwsAttributeValue] =
    syncStub
      .getItem(
        GetItemRequest
          .builder()
          .tableName(table)
          .key(Map("id" -> AwsAttributeValue.builder().s("1").build()).asJava)
          .build()
      )
      .item()

  // -- put ------------------------------------------------------------------

  @Benchmark def directPut: Unit         = direct.run(putQuery)
  @Benchmark def futurePut: Unit         = await(future.run(putQuery))
  @Benchmark def rawPut: PutItemResponse =
    syncStub.putItem(PutItemRequest.builder().tableName(table).item(cannedItem).build())

  // -- conditional update -------------------------------------------------

  @Benchmark def directConditionalUpdate: Unit            = direct.run(updateQuery)
  @Benchmark def futureConditionalUpdate: Unit            = await(future.run(updateQuery))
  @Benchmark def rawConditionalUpdate: UpdateItemResponse =
    syncStub.updateItem(
      UpdateItemRequest
        .builder()
        .tableName(table)
        .key(Map("id" -> AwsAttributeValue.builder().s("1").build()).asJava)
        .updateExpression("SET #n = :v1")
        .conditionExpression("#n = :v0")
        .expressionAttributeNames(Map("#n" -> "n").asJava)
        .expressionAttributeValues(
          Map(
            ":v1" -> AwsAttributeValue.builder().n("1").build(),
            ":v0" -> AwsAttributeValue.builder().n("0").build()
          ).asJava
        )
        .build()
    )

  // -- zipPar of two gets ---------------------------------------------------

  @Benchmark def directZipPar2: (Option[Item], Option[Item]) = direct.run(zipQuery)
  @Benchmark def futureZipPar2: (Option[Item], Option[Item]) = await(future.run(zipQuery))
}
