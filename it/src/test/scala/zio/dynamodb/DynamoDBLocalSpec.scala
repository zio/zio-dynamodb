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

import cats.effect.IO
import cats.effect.unsafe.implicits.{ global => ceRuntime }
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName
import software.amazon.awssdk.auth.credentials.{ AwsBasicCredentials, StaticCredentialsProvider }
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.dynamodb.{ DynamoDbAsyncClient, DynamoDbClient, DynamoDbClientBuilder }

import java.time.Duration
import zio._
import zio.test.{ TestResult, ZIOSpec }

import java.net.URI
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.ExecutionContext

// Bundles the async client (for admin ops) with a Task-based interpreter (for query ops).
final case class DynamoDBEnv(asyncClient: DynamoDbAsyncClient, interpreter: Interpreter[Task])

// Starts a DynamoDB Local container once per suite and exposes it as a DynamoDbAsyncClient.
// Concrete specs extend this, wire an env layer with their chosen interpreter, and call
// withSingleIdKeyTable / withIdAndYearKeyTable in each test.
abstract class DynamoDBLocalSpec extends ZIOSpec[DynamoDbAsyncClient] {

  override val bootstrap: ZLayer[Any, Throwable, DynamoDbAsyncClient] =
    ZLayer.scoped {
      ZIO
        .acquireRelease(
          ZIO.attempt {
            val container = new GenericContainer(DockerImageName.parse("amazon/dynamodb-local:latest")) {}
            container.addExposedPort(8000)
            container.setCommand("-jar", "DynamoDBLocal.jar", "-inMemory", "-sharedDb")
            container.waitingFor(Wait.forListeningPort())
            container.start()
            container
          }
        )(c => ZIO.succeed(c.stop()))
        .map { container =>
          val endpoint = URI.create(s"http://${container.getHost}:${container.getMappedPort(8000)}")
          // connectionMaxIdleTime(1ms) prevents Netty from reusing connections between
          // sequential test requests, avoiding the LastHttpContent encoder state bug.
          DynamoDbAsyncClient
            .builder()
            .endpointOverride(endpoint)
            .credentialsProvider(DynamoDBLocalSpec.credentials)
            .region(DynamoDBLocalSpec.region)
            .httpClientBuilder(
              NettyNioAsyncHttpClient
                .builder()
                .connectionMaxIdleTime(Duration.ofMillis(1))
            )
            .build()
        }
    }

  // -- Table structure definitions -----------------------------------------

  // -- Interpreters ----------------------------------------------------------
  // One env layer per interpreter. The shared suites are written against Interpreter[Task], so each non-ZIO
  // interpreter is bridged into Task.

  protected val zioEnvLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(ZIO.serviceWith[DynamoDbAsyncClient](client => DynamoDBEnv(client, ZioInterpreter.fromAsyncClient(client))))

  protected def ceBridge(ceInterp: CEInterpreter[IO]): Interpreter[Task] =
    new Interpreter[Task] {
      def run[A](q: DynamoDBQuery[_, A]): Task[A] =
        ZIO.fromFuture(_ => ceInterp.run(q).unsafeToFuture()(ceRuntime))
    }

  protected val ceEnvLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(
      ZIO.serviceWith[DynamoDbAsyncClient](client =>
        DynamoDBEnv(client, ceBridge(CEInterpreter.fromAsyncClient[IO](client)))
      )
    )

  protected def futureBridge(interp: FutureInterpreter): Interpreter[Task] =
    new Interpreter[Task] {
      def run[A](q: DynamoDBQuery[_, A]): Task[A] =
        ZIO.fromFuture(_ => interp.run(q))
    }

  protected val futureEnvLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(
      ZIO.serviceWith[DynamoDbAsyncClient](client =>
        DynamoDBEnv(client, futureBridge(FutureInterpreter.fromAsyncClient(client)(ExecutionContext.global)))
      )
    )

  // A blocking client for the same container, built once per async client. Like the async client, it isn't closed.
  protected def blockingClient(async: DynamoDbAsyncClient): DynamoDbClient =
    DynamoDBLocalSpec.blockingClients.computeIfAbsent(
      async,
      a => DynamoDBLocalSpec.blockingClientAt(a.serviceClientConfiguration().endpointOverride().get())
    )

  // Runs a DirectInterpreter on ZIO's blocking pool, so the shared Task-based suites can run it.
  protected def directBridge(interp: DirectInterpreter): Interpreter[Task] =
    new Interpreter[Task] {
      def run[A](q: DynamoDBQuery[_, A]): Task[A] = ZIO.attemptBlocking(interp.run(q))
    }

  protected val directEnvLayer: URLayer[DynamoDbAsyncClient, DynamoDBEnv] =
    ZLayer(
      ZIO.serviceWith[DynamoDbAsyncClient](client =>
        DynamoDBEnv(client, directBridge(DirectInterpreter.fromClient(blockingClient(client))))
      )
    )

  protected def singleIdKeyTable(tableName: String): DynamoDBQuery[Any, Unit] =
    DynamoDBQuery.createTable(
      tableName,
      KeySchema("id"),
      AttributeDefinition.attrDefnString("id")
    )(BillingMode.PayPerRequest)

  protected def idAndYearKeyTable(tableName: String): DynamoDBQuery[Any, Unit] =
    DynamoDBQuery.createTable(
      tableName,
      KeySchema("id", "year"),
      AttributeDefinition.attrDefnString("id"),
      AttributeDefinition.attrDefnString("year")
    )(BillingMode.PayPerRequest)

  protected def idTableWithCategoryGsi(tableName: String): DynamoDBQuery[Any, Unit] =
    DynamoDBQuery
      .createTable(
        tableName,
        KeySchema("id"),
        AttributeDefinition.attrDefnString("id"),
        AttributeDefinition.attrDefnString("category")
      )(BillingMode.PayPerRequest)
      .gsi("category-index", KeySchema("category"), ProjectionType.All)

  protected def idYearTableWithScoreLsi(tableName: String): DynamoDBQuery[Any, Unit] =
    DynamoDBQuery
      .createTable(
        tableName,
        KeySchema("id", "year"),
        AttributeDefinition.attrDefnString("id"),
        AttributeDefinition.attrDefnString("year"),
        AttributeDefinition.attrDefnString("score")
      )(BillingMode.PayPerRequest)
      .lsi("score-index", KeySchema("id", "score"))

  // -- Scoped table lifecycle -----------------------------------------------
  // Creates a UUID-named table on acquire; deletes it on scope exit regardless of outcome.

  protected def managedTable(
    tableDefinition: String => DynamoDBQuery[Any, Unit]
  ): ZIO[DynamoDBEnv & Scope, Throwable, String] =
    ZIO.acquireRelease(
      for {
        env <- ZIO.service[DynamoDBEnv]
        tableName = s"test-${UUID.randomUUID()}"
        _   <- env.interpreter.run(tableDefinition(tableName))
      } yield tableName
    )(tableName => ZIO.serviceWithZIO[DynamoDBEnv](_.interpreter.run(DynamoDBQuery.deleteTable(tableName))).orDie)

  // -- Convenience wrappers ------------------------------------------------

  protected def withSingleIdKeyTable(
    f: (String, Interpreter[Task]) => ZIO[Any, Throwable, TestResult]
  ): ZIO[DynamoDBEnv, Throwable, TestResult] =
    ZIO.scoped {
      for {
        table  <- managedTable(singleIdKeyTable)
        env    <- ZIO.service[DynamoDBEnv]
        result <- f(table, env.interpreter)
      } yield result
    }

  protected def withIdAndYearKeyTable(
    f: (String, Interpreter[Task]) => ZIO[Any, Throwable, TestResult]
  ): ZIO[DynamoDBEnv, Throwable, TestResult] =
    ZIO.scoped {
      for {
        table  <- managedTable(idAndYearKeyTable)
        env    <- ZIO.service[DynamoDBEnv]
        result <- f(table, env.interpreter)
      } yield result
    }

  protected def withGsiTable(
    f: (String, Interpreter[Task]) => ZIO[Any, Throwable, TestResult]
  ): ZIO[DynamoDBEnv, Throwable, TestResult] =
    ZIO.scoped {
      for {
        table  <- managedTable(idTableWithCategoryGsi)
        env    <- ZIO.service[DynamoDBEnv]
        result <- f(table, env.interpreter)
      } yield result
    }

  protected def withLsiTable(
    f: (String, Interpreter[Task]) => ZIO[Any, Throwable, TestResult]
  ): ZIO[DynamoDBEnv, Throwable, TestResult] =
    ZIO.scoped {
      for {
        table  <- managedTable(idYearTableWithScoreLsi)
        env    <- ZIO.service[DynamoDBEnv]
        result <- f(table, env.interpreter)
      } yield result
    }
}

object DynamoDBLocalSpec {
  val credentials: StaticCredentialsProvider =
    StaticCredentialsProvider.create(AwsBasicCredentials.create("dummy", "dummy"))
  val region: Region                         = Region.US_EAST_1

  private val blockingClients = new ConcurrentHashMap[DynamoDbAsyncClient, DynamoDbClient]()

  // A blocking client for `endpoint`, on the SDK's default HTTP client.
  def blockingClientAt(
    endpoint: URI,
    configure: DynamoDbClientBuilder => DynamoDbClientBuilder = identity
  ): DynamoDbClient =
    configure(
      DynamoDbClient.builder().endpointOverride(endpoint).credentialsProvider(credentials).region(region)
    ).build()
}
