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

import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration
import software.amazon.awssdk.core.exception.{ AbortedException, ApiCallTimeoutException }
import software.amazon.awssdk.http.apache5.Apache5HttpClient
import software.amazon.awssdk.services.dynamodb.{ DynamoDbAsyncClient, DynamoDbClient }
import software.amazon.awssdk.services.dynamodb.model.{ GetItemRequest, GetItemResponse, ResourceNotFoundException }
import zio._
import zio.dynamodb.ProjectionExpression.$
import zio.test.Assertion._
import zio.test._

import java.net.{ ServerSocket, Socket, URI }
import java.time.{ Duration => JDuration }
import java.util.UUID
import java.util.concurrent.{ ConcurrentLinkedQueue, CountDownLatch, TimeUnit }
import java.util.concurrent.atomic.{ AtomicLong, AtomicReference }
import scala.concurrent.duration.FiniteDuration
import scala.util.Try

// What only the direct interpreter has: errors thrown from `run`, `zipPar` on threads, and how a blocked call ends.
// The shared Low-Level, High-Level, transaction and interceptor specs also run it, through `directEnvLayer`.
// Tests marked JDK 21+ check the supported behaviour; on JDK 17 they're ignored, and the rest run on the
// platform-thread fallback.
object DirectInterpreterItSpec extends DynamoDBLocalSpec {

  private val oneMilli = FiniteDuration(1, TimeUnit.MILLISECONDS)

  private val retries: Option[EffectfulRetryPolicy[DirectInterpreter.Id]] =
    Some(DirectRetryPolicies.fullJitter(maxRetries = 3, baseDelay = oneMilli, maxDelay = oneMilli))

  private def caught(f: => Any): Option[Throwable] = Try(f).failed.toOption

  // Call it straight after the operation being timed, into a val: assertTrue evaluates its expressions only after the
  // test body (and the server's `finally`) has finished.
  private def millisSince(start: Long): Long = (java.lang.System.nanoTime() - start) / 1000000

  // Runs `body` with a direct interpreter on the container and a fresh table keyed on "id", deleted afterwards.
  private def withTable(body: (DirectInterpreter, String) => TestResult): RIO[DynamoDbAsyncClient, TestResult] =
    ZIO.serviceWithZIO[DynamoDbAsyncClient] { async =>
      ZIO.attemptBlocking {
        val ddb   = DirectInterpreter.fromClient(blockingClient(async))
        val table = s"test-${UUID.randomUUID()}"
        ddb.run(singleIdKeyTable(table))
        try body(ddb, table)
        finally ddb.run(DynamoDBQuery.deleteTable(table))
      }
    }

  // A server that accepts connections and never answers, so a call to it blocks reading the response.
  private final class SilentServer {
    private val socket   = new ServerSocket(0)
    private val accepted = new ConcurrentLinkedQueue[Socket]()
    val connected        = new CountDownLatch(1)
    private val acceptor = new Thread(() =>
      while (!socket.isClosed) Try(socket.accept()).foreach { s => accepted.add(s); connected.countDown() }
    )
    acceptor.setDaemon(true)
    acceptor.start()

    def connections: Int = accepted.size

    def client(
      socketTimeout: JDuration = JDuration.ofSeconds(30),
      apiCallTimeout: Option[JDuration] = None
    ): DynamoDbClient =
      DynamoDBLocalSpec.blockingClientAt(
        URI.create(s"http://localhost:${socket.getLocalPort}"),
        b => {
          b.httpClientBuilder(Apache5HttpClient.builder().socketTimeout(socketTimeout))
          apiCallTimeout.foreach(t =>
            b.overrideConfiguration(ClientOverrideConfiguration.builder().apiCallTimeout(t).build())
          )
          b
        }
      )

    def close(): Unit = { socket.close(); accepted.forEach(s => Try(s.close())) }
  }

  private def withSilentServer(body: SilentServer => TestResult): Task[TestResult] =
    ZIO.attemptBlocking {
      val server = new SilentServer
      try body(server)
      finally server.close()
    }

  private val getOne: DynamoDBQuery[Any, Option[Item]] = DynamoDBQuery.getItem("t", PrimaryKey("id" -> "1"))

  private val errorTests = suite("errors")(
    test("a failed condition throws ConditionFailed") {
      withTable { (ddb, table) =>
        ddb.run(DynamoDBQuery.putItem(table, Item("id" -> "a", "v" -> 1)))
        val error = caught(ddb.run(DynamoDBQuery.putItem(table, Item("id" -> "a", "v" -> 2)).where($("v") === 0)))
        assert(error)(isSome(isSubtype[DynamoDBError.ConditionFailed](anything)))
      }
    },
    test("a query built wrongly throws QueryBuilderError when run, not while built") {
      withTable { (ddb, table) =>
        val query = DynamoDBQuery.getItem(table, PrimaryKey("id" -> "a")).segment(1, 2)
        assert(caught(ddb.run(query)))(isSome(isSubtype[DynamoDBError.QueryBuilderError](anything)))
      }
    }
  )

  private val zipParTests = suite("zipPar")(
    test("runs both sides at the same time") {
      ZIO.serviceWithZIO[DynamoDbAsyncClient] { async =>
        ZIO.attemptBlocking {
          val real        = blockingClient(async)
          val bothStarted = new CountDownLatch(2)
          // Each get waits for the other to start, so run one after the other they would fail.
          val latched     = new DynamoDbClient {
            def serviceName(): String                                  = real.serviceName()
            def close(): Unit                                          = ()
            override def getItem(req: GetItemRequest): GetItemResponse = {
              bothStarted.countDown()
              if (!bothStarted.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("ran one side at a time")
              real.getItem(req)
            }
          }
          val plain       = DirectInterpreter.fromClient(real)
          val table       = s"test-${UUID.randomUUID()}"
          plain.run(singleIdKeyTable(table))
          try {
            plain.run(DynamoDBQuery.putItem(table, Item("id" -> "a")))
            plain.run(DynamoDBQuery.putItem(table, Item("id" -> "b")))
            val get    = (id: String) => DynamoDBQuery.getItem(table, PrimaryKey("id" -> id))
            val (a, b) = DirectInterpreter.fromClient(latched).run(get("a").zipPar(get("b")))
            assertTrue(a.contains(Item("id" -> "a")), b.contains(Item("id" -> "b")))
          } finally plain.run(DynamoDBQuery.deleteTable(table))
        }
      }
    }
  )

  private val blockedCallTests = suite("a call the server never answers")(
    test("apiCallTimeout ends it with ApiCallTimeoutException, and it isn't retried") {
      withSilentServer { server =>
        val ddb     = DirectInterpreter.fromClient(
          server.client(apiCallTimeout = Some(JDuration.ofSeconds(1))),
          defaultRetryPolicy = retries
        )
        val start   = java.lang.System.nanoTime()
        val error   = caught(ddb.run(getOne))
        val elapsed = millisSince(start)
        assert(error)(isSome(isSubtype[ApiCallTimeoutException](anything))) &&
        assertTrue(elapsed < 5000L, server.connections == 1)
      }
    },
    test("an interrupt ends it with AbortedException at the next socket timeout, and it isn't retried") {
      withSilentServer { server =>
        val ddb     = DirectInterpreter.fromClient(
          server.client(socketTimeout = JDuration.ofSeconds(2)),
          defaultRetryPolicy = retries
        )
        val outcome = new AtomicReference[Option[Throwable]](None)
        val caller  = new Thread(() => outcome.set(caught(ddb.run(getOne))))
        caller.start()
        server.connected.await(5, TimeUnit.SECONDS)
        caller.interrupt()
        caller.join(10000)
        assert(outcome.get)(isSome(isSubtype[AbortedException](anything))) &&
        assertTrue(!caller.isAlive, server.connections == 1)
      }
    },
    test("cancelling it on the default executor ends it within milliseconds (virtual threads, JDK 21+)") {
      withSilentServer { server =>
        val ddb     = DirectInterpreter.fromClient(server.client())
        val outcome = new AtomicReference[Option[Throwable]](None)
        val done    = new CountDownLatch(1)
        val task    = DirectInterpreter.defaultExecutor.submit(new Runnable {
          def run(): Unit = { outcome.set(caught(ddb.run(getOne))); done.countDown() }
        })
        server.connected.await(5, TimeUnit.SECONDS)
        val start   = java.lang.System.nanoTime()
        task.cancel(true)
        val ended   = done.await(5, TimeUnit.SECONDS)
        val elapsed = millisSince(start)
        assert(outcome.get)(isSome(isSubtype[AbortedException](anything))) &&
        assertTrue(ended, elapsed < 1000L)
      }
    } @@ TestAspect.ifProp("java.specification.version")(_.toInt >= 21),
    test("a failing left side of a zipPar ends the right side's call within milliseconds (virtual threads, JDK 21+)") {
      withSilentServer { server =>
        val silent     = server.client()
        val leftFailed = new AtomicLong(0L)
        val rightError = new AtomicReference[Option[Throwable]](None)
        val rightEnded = new CountDownLatch(1)
        // "right" blocks on the silent server; "left" fails once the right side's request has reached it.
        val routed     = new DynamoDbClient {
          def serviceName(): String                                  = silent.serviceName()
          def close(): Unit                                          = ()
          override def getItem(req: GetItemRequest): GetItemResponse =
            if (req.key().get("id").s() == "right")
              try silent.getItem(req)
              catch {
                case t: Throwable =>
                  rightError.set(Some(t))
                  throw t
              } finally rightEnded.countDown()
            else {
              server.connected.await(5, TimeUnit.SECONDS)
              leftFailed.set(java.lang.System.nanoTime())
              throw ResourceNotFoundException.builder().message("no table").build()
            }
        }
        val get        = (id: String) => DynamoDBQuery.getItem("t", PrimaryKey("id" -> id))
        val error      = caught(DirectInterpreter.fromClient(routed).run(get("left").zipPar(get("right"))))
        val ended      = rightEnded.await(5, TimeUnit.SECONDS)
        val elapsed    = millisSince(leftFailed.get)
        assert(error)(isSome(isSubtype[ResourceNotFoundException](anything))) &&
        assert(rightError.get)(isSome(isSubtype[AbortedException](anything))) &&
        assertTrue(ended, elapsed < 1000L)
      }
    } @@ TestAspect.ifProp("java.specification.version")(_.toInt >= 21),
    test("a failing right side of a zipPar ends the left side's call within milliseconds (virtual threads, JDK 21+)") {
      withSilentServer { server =>
        val silent       = server.client()
        val sideFailed   = new AtomicLong(0L)
        val blockedError = new AtomicReference[Option[Throwable]](None)
        val blockedEnded = new CountDownLatch(1)
        // "left" blocks on the silent server; "right" fails once the left side's request has reached it.
        val routed       = new DynamoDbClient {
          def serviceName(): String                                  = silent.serviceName()
          def close(): Unit                                          = ()
          override def getItem(req: GetItemRequest): GetItemResponse =
            if (req.key().get("id").s() == "left")
              try silent.getItem(req)
              catch {
                case t: Throwable =>
                  blockedError.set(Some(t))
                  throw t
              } finally blockedEnded.countDown()
            else {
              server.connected.await(5, TimeUnit.SECONDS)
              sideFailed.set(java.lang.System.nanoTime())
              throw ResourceNotFoundException.builder().message("no table").build()
            }
        }
        val get          = (id: String) => DynamoDBQuery.getItem("t", PrimaryKey("id" -> id))
        val error        = caught(DirectInterpreter.fromClient(routed).run(get("left").zipPar(get("right"))))
        val ended        = blockedEnded.await(5, TimeUnit.SECONDS)
        val elapsed      = millisSince(sideFailed.get)
        assert(error)(isSome(isSubtype[ResourceNotFoundException](anything))) &&
        assert(blockedError.get)(isSome(isSubtype[AbortedException](anything))) &&
        assertTrue(ended, elapsed < 1000L)
      }
    } @@ TestAspect.ifProp("java.specification.version")(_.toInt >= 21)
  )

  def spec = suite("DirectInterpreter IT")(errorTests, zipParTests, blockedCallTests) @@ TestAspect.sequential
}
