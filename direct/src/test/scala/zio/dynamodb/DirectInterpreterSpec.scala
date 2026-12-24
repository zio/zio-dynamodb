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

import software.amazon.awssdk.awscore.exception.AwsErrorDetails
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model.{
  AttributeValue => AwsAttrValue,
  BatchGetItemRequest,
  BatchGetItemResponse,
  ConditionalCheckFailedException,
  GetItemRequest,
  GetItemResponse,
  KeysAndAttributes,
  ProvisionedThroughputExceededException,
  PutItemRequest,
  PutItemResponse,
  ResourceNotFoundException
}
import zio.dynamodb.DirectInterpreter.Id
import zio.dynamodb.ProjectionExpression.$
import zio.test._
import zio.test.Assertion._

import java.util.concurrent.{ CountDownLatch, TimeUnit }
import java.util.concurrent.atomic.{ AtomicBoolean, AtomicInteger }
import scala.jdk.CollectionConverters._
import scala.concurrent.duration._
import scala.util.Try

object DirectInterpreterSpec extends ZIOSpecDefault {

  private def awsStr(s: String): AwsAttrValue = AwsAttrValue.builder().s(s).build()

  private def itemResponse(id: String): GetItemResponse =
    GetItemResponse.builder().item(Map("id" -> awsStr(id)).asJava).build()

  // An SDK client that answers GetItem / PutItem / BatchGetItem with the given functions.
  private def stubClient(
    get: GetItemRequest => GetItemResponse = req => itemResponse(req.key().get("id").s()),
    put: PutItemRequest => PutItemResponse = _ => PutItemResponse.builder().build(),
    batchGet: BatchGetItemRequest => BatchGetItemResponse = _ => BatchGetItemResponse.builder().build()
  ): DynamoDbClient =
    new DynamoDbClient {
      def serviceName(): String                                                 = "dynamodb"
      def close(): Unit                                                         = ()
      override def getItem(req: GetItemRequest): GetItemResponse                = get(req)
      override def putItem(req: PutItemRequest): PutItemResponse                = put(req)
      override def batchGetItem(req: BatchGetItemRequest): BatchGetItemResponse = batchGet(req)
    }

  private def getA: DynamoDBQuery[Any, Option[Item]] = DynamoDBQuery.getItem("t", PrimaryKey("id" -> "a"))
  private def getB: DynamoDBQuery[Any, Option[Item]] = DynamoDBQuery.getItem("t", PrimaryKey("id" -> "b"))

  private def throttled: Throwable =
    ProvisionedThroughputExceededException
      .builder()
      .message("throttled")
      .statusCode(400)
      .awsErrorDetails(AwsErrorDetails.builder().errorCode("ProvisionedThroughputExceededException").build())
      .build()

  // Fails with `error` the first `failures` times, then reads the item.
  private def failingGet(calls: AtomicInteger, failures: Int, error: => Throwable): GetItemRequest => GetItemResponse =
    req => if (calls.incrementAndGet() <= failures) throw error else itemResponse(req.key().get("id").s())

  private val fastRetries: EffectfulRetryPolicy[Id] =
    DirectRetryPolicies.fullJitter(maxRetries = 3, baseDelay = 1.millis, maxDelay = 1.millis)

  private def caught(f: => Any): Option[Throwable] = Try(f).failed.toOption

  private val runSuite = suite("run")(
    test("returns the query's result") {
      val result = DirectInterpreter.fromClient(stubClient()).run(getA)
      assertTrue(result.contains(Item("id" -> "a")))
    },
    test("throws a failed condition as ConditionFailed") {
      val interp = DirectInterpreter.fromClient(
        stubClient(put = _ => throw ConditionalCheckFailedException.builder().message("failed").build())
      )
      val query  = DynamoDBQuery.putItem("t", Item("id" -> "a")).where($("v") === 0)
      assert(caught(interp.run(query)))(isSome(isSubtype[DynamoDBError.ConditionFailed](anything)))
    },
    test("throws an AWS SDK exception as it is, not wrapped") {
      val interp = DirectInterpreter.fromClient(
        stubClient(get = _ => throw ResourceNotFoundException.builder().message("no table").build())
      )
      assert(caught(interp.run(getA)))(isSome(isSubtype[ResourceNotFoundException](anything)))
    },
    test("throws a query that can't be sent as QueryBuilderError, without calling DynamoDB") {
      val calls  = new AtomicInteger(0)
      val interp = DirectInterpreter.fromClient(stubClient(batchGet = unprocessedOnce(calls)))
      val query  = DynamoDBQuery.batchGetItem(List("a", "a"))(id => DynamoDBQuery.GetItem("t", PrimaryKey("id" -> id)))
      assert(caught(interp.run(query)))(isSome(isSubtype[DynamoDBError.QueryBuilderError](anything))) &&
      assertTrue(calls.get == 0)
    },
    test("running a query again calls DynamoDB again") {
      val calls  = new AtomicInteger(0)
      val interp = DirectInterpreter.fromClient(stubClient(get = failingGet(calls, failures = 0, throttled)))
      interp.run(getA)
      interp.run(getA)
      assertTrue(calls.get == 2)
    }
  )

  private val retrySuite = suite("retries")(
    test("defaultRetryPolicy calls DynamoDB again after a retryable failure") {
      val calls  = new AtomicInteger(0)
      val interp = DirectInterpreter.fromClient(
        stubClient(get = failingGet(calls, failures = 2, throttled)),
        defaultRetryPolicy = Some(fastRetries)
      )
      assertTrue(interp.run(getA).contains(Item("id" -> "a"))) && assertTrue(calls.get == 3)
    },
    test("no defaultRetryPolicy: the failure is thrown after one call") {
      val calls  = new AtomicInteger(0)
      val interp = DirectInterpreter.fromClient(stubClient(get = failingGet(calls, failures = 1, throttled)))
      assert(caught(interp.run(getA)))(isSome(isSubtype[ProvisionedThroughputExceededException](anything))) &&
      assertTrue(calls.get == 1)
    },
    test("the retry interceptor is called before each retry") {
      val calls    = new AtomicInteger(0)
      val attempts = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
      val onRetry  = new RetryInterceptor[Id] {
        def onRetry(meta: DynamoDBRetryMetadata, error: Throwable, attempt: Int): Unit = { attempts.add(attempt); () }
      }
      val interp   = DirectInterpreter.fromClient(
        stubClient(get = failingGet(calls, failures = 2, throttled)),
        interceptors = InterceptorConfig[Id](retry = Some(onRetry)),
        defaultRetryPolicy = Some(fastRetries)
      )
      interp.run(getA)
      assertTrue(attempts.asScala.toList == List(0, 1))
    },
    test("an exhausted retry quota stops retries") {
      val calls  = new AtomicInteger(0)
      val interp = DirectInterpreter.fromClient(
        stubClient(get = failingGet(calls, failures = 1, throttled)),
        defaultRetryPolicy = Some(fastRetries),
        retryQuota = Some(DirectRetryQuota.standard(capacity = 0))
      )
      assert(caught(interp.run(getA)))(isSome(isSubtype[ProvisionedThroughputExceededException](anything))) &&
      assertTrue(calls.get == 1)
    },
    test("a long retry loop doesn't grow the stack") {
      val calls   = new AtomicInteger(0)
      val depths  = new java.util.concurrent.ConcurrentHashMap[Int, Int]()
      val retries = 20000
      val get     = (req: GetItemRequest) => {
        val n = calls.incrementAndGet()
        if (n == 10 || n == 1000) depths.put(n, Thread.currentThread().getStackTrace.length)
        if (n <= retries) throw throttled else itemResponse(req.key().get("id").s())
      }
      val noDelay = DirectRetryPolicies.statefulCustom(())((_, _) => ((), Some(Duration.Zero)))
      val interp  =
        DirectInterpreter.fromClient(stubClient(get = get), defaultRetryPolicy = Some(noDelay), retryQuota = None)
      val result  = new java.util.concurrent.atomic.AtomicReference[Try[Option[Item]]]()
      // A small stack, so a loop that used a few frames per retry would overflow long before the last one.
      val caller  = new Thread(null, () => result.set(Try(interp.run(getA))), "small-stack", 256L * 1024)
      caller.start()
      caller.join(60000)
      assertTrue(result.get.toOption.flatten.contains(Item("id" -> "a")), depths.get(10) == depths.get(1000))
    },
    test("statefulCustom passes its state from one attempt to the next") {
      val calls  = new AtomicInteger(0)
      val seen   = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
      val policy = DirectRetryPolicies.statefulCustom(10) { (state, _) =>
        seen.add(state)
        (state + 1, Some(1.millis))
      }
      val interp = DirectInterpreter.fromClient(
        stubClient(get = failingGet(calls, failures = 2, throttled)),
        defaultRetryPolicy = Some(policy)
      )
      interp.run(getA)
      assertTrue(seen.asScala.toList == List(10, 11))
    }
  )

  // A first BatchGetItem leaves key "a" unprocessed; later calls process everything.
  private def unprocessedOnce(calls: AtomicInteger): BatchGetItemRequest => BatchGetItemResponse =
    _ =>
      if (calls.incrementAndGet() == 1)
        BatchGetItemResponse
          .builder()
          .unprocessedKeys(Map("t" -> KeysAndAttributes.builder().keys(Map("id" -> awsStr("a")).asJava).build()).asJava)
          .build()
      else BatchGetItemResponse.builder().build()

  private val batchGetA: DynamoDBQuery[Any, Batch.GetResult] =
    DynamoDBQuery.batchGetItem(List("a"))(id => DynamoDBQuery.GetItem("t", PrimaryKey("id" -> id)))

  private val batchSuite = suite("batch unprocessed retry")(
    test("resubmits unprocessed keys by default") {
      val calls  = new AtomicInteger(0)
      val result = DirectInterpreter.fromClient(stubClient(batchGet = unprocessedOnce(calls))).run(batchGetA)
      assertTrue(result.outcome == Batch.BatchOutcome.Complete) && assertTrue(calls.get == 2)
    },
    test("defaultBatchUnprocessedRetryPolicy = None returns Incomplete") {
      val calls  = new AtomicInteger(0)
      val interp = DirectInterpreter.fromClient(
        stubClient(batchGet = unprocessedOnce(calls)),
        defaultBatchUnprocessedRetryPolicy = None
      )
      assert(interp.run(batchGetA).outcome)(isSubtype[Batch.BatchOutcome.Incomplete[_]](anything)) &&
      assertTrue(calls.get == 1)
    }
  )

  private val interceptorSuite = suite("response interceptor")(
    test("accumulating collects each call's metadata in call order") {
      val acc    = DirectResponseInterceptor.accumulating()
      val interp = DirectInterpreter.fromClient(
        stubClient(),
        interceptors = InterceptorConfig[Id](response = Some(acc.interceptor))
      )
      interp.run(getA)
      interp.run(DynamoDBQuery.putItem("u", Item("id" -> "a")))
      assert(acc.results().toList)(
        hasSize[DynamoDBResponseMetadata](equalTo(2)) &&
          hasFirst[DynamoDBResponseMetadata](
            isSubtype[DynamoDBResponseMetadata.GetItem](hasField("tableName", _.tableName, equalTo("t")))
          ) &&
          hasLast[DynamoDBResponseMetadata](
            isSubtype[DynamoDBResponseMetadata.PutItem](hasField("tableName", _.tableName, equalTo("u")))
          )
      )
    },
    test("a fresh accumulator starts empty") {
      assertTrue(DirectResponseInterceptor.accumulating().results().isEmpty)
    }
  )

  private val zipParSuite = suite("zipPar")(
    test("runs both sides on a passed-in executor, and doesn't shut it down") {
      val executor = new java.util.concurrent.ThreadPoolExecutor(
        0,
        Int.MaxValue,
        60L,
        TimeUnit.SECONDS,
        new java.util.concurrent.SynchronousQueue[Runnable]()
      )
      try {
        val (a, b)   = DirectInterpreter.fromClient(stubClient(), executor = executor).run(getA.zipPar(getB))
        // Read now: assertTrue evaluates its expressions after this block's `finally` has shut the executor down.
        val tasks    = executor.getTaskCount
        val shutDown = executor.isShutdown
        assertTrue(a.contains(Item("id" -> "a")), b.contains(Item("id" -> "b")), tasks == 2L, !shutDown)
      } finally executor.shutdown()
    },
    test("runs both sides at the same time") {
      // Each call waits for the other to start, so run one after the other they would time out.
      val bothStarted = new CountDownLatch(2)
      val interp      = DirectInterpreter.fromClient(stubClient(get = { req =>
        bothStarted.countDown()
        if (!bothStarted.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("ran one side at a time")
        itemResponse(req.key().get("id").s())
      }))
      val (a, b)      = interp.run(getA.zipPar(getB))
      assertTrue(a.contains(Item("id" -> "a"))) && assertTrue(b.contains(Item("id" -> "b")))
    },
    test("throws the right side's failure as it is, not wrapped") {
      val interp = DirectInterpreter.fromClient(stubClient(get = { req =>
        if (req.key().get("id").s() == "b") throw ResourceNotFoundException.builder().message("no table").build()
        itemResponse("a")
      }))
      assert(caught(interp.run(getA.zipPar(getB))))(isSome(isSubtype[ResourceNotFoundException](anything)))
    },
    test("a failing right side ends run without waiting for the left side, and interrupts it") {
      // The right side fails only once the left side is running: cancelled before it starts, the left side would
      // never run, which is correct but leaves nothing to interrupt.
      val leftStarted     = new CountDownLatch(1)
      val leftInterrupted = new AtomicBoolean(false)
      val leftDone        = new CountDownLatch(1)
      val interp          = DirectInterpreter.fromClient(stubClient(get = { req =>
        if (req.key().get("id").s() == "a") {
          leftStarted.countDown()
          try Thread.sleep(10000)
          catch { case _: InterruptedException => leftInterrupted.set(true) }
          finally leftDone.countDown()
          itemResponse("a")
        } else {
          leftStarted.await(5, TimeUnit.SECONDS)
          throw ResourceNotFoundException.builder().message("no table").build()
        }
      }))
      val start           = java.lang.System.nanoTime()
      val error           = caught(interp.run(getA.zipPar(getB)))
      val elapsedMillis   = (java.lang.System.nanoTime() - start) / 1000000
      val finished        = leftDone.await(5, TimeUnit.SECONDS)
      assert(error)(isSome(isSubtype[ResourceNotFoundException](anything))) &&
      assertTrue(elapsedMillis < 2000L, finished, leftInterrupted.get)
    },
    test("a failing left side interrupts the right side") {
      val rightStarted     = new CountDownLatch(1)
      val rightInterrupted = new AtomicBoolean(false)
      val rightDone        = new CountDownLatch(1)
      val interp           = DirectInterpreter.fromClient(stubClient(get = { req =>
        if (req.key().get("id").s() == "a") {
          rightStarted.await(5, TimeUnit.SECONDS)
          throw ResourceNotFoundException.builder().message("no table").build()
        } else {
          rightStarted.countDown()
          try Thread.sleep(10000)
          catch { case _: InterruptedException => rightInterrupted.set(true) }
          finally rightDone.countDown()
          itemResponse("b")
        }
      }))
      val error            = caught(interp.run(getA.zipPar(getB)))
      val finished         = rightDone.await(5, TimeUnit.SECONDS)
      assert(error)(isSome(isSubtype[ResourceNotFoundException](anything))) &&
      assertTrue(finished, rightInterrupted.get)
    }
  )

  private val executorSuite = suite("defaultExecutor")(
    test("its threads don't keep the JVM alive") {
      val daemon = DirectInterpreter.defaultExecutor.submit(new java.util.concurrent.Callable[Boolean] {
        def call(): Boolean = Thread.currentThread().isDaemon
      })
      assertTrue(daemon.get(5, TimeUnit.SECONDS))
    },
    test("falls back to daemon platform threads when virtual threads can't be created") {
      // As on JDK 19 / 20 without --enable-preview: the method exists, but calling it throws.
      val fallback = DirectInterpreter.executorOr(() =>
        throw new java.lang.reflect.InvocationTargetException(
          new UnsupportedOperationException("Preview Features not enabled")
        )
      )
      try {
        val daemon = fallback.submit(new java.util.concurrent.Callable[Boolean] {
          def call(): Boolean = Thread.currentThread().isDaemon
        })
        assertTrue(daemon.get(5, TimeUnit.SECONDS))
      } finally fallback.shutdown()
    },
    test("its threads are virtual threads (JDK 21+)") {
      // Thread.isVirtual doesn't exist before JDK 21, so it's called reflectively.
      val virtual = DirectInterpreter.defaultExecutor.submit(new java.util.concurrent.Callable[Boolean] {
        def call(): Boolean =
          classOf[Thread].getMethod("isVirtual").invoke(Thread.currentThread()).asInstanceOf[Boolean]
      })
      assertTrue(virtual.get(5, TimeUnit.SECONDS))
    } @@ TestAspect.ifProp("java.specification.version")(_.toInt >= 21)
  )

  private val quotaSuite = suite("DirectRetryQuota.standard")(
    test("refuses a cost above the balance, and credit never raises it past capacity") {
      val quota = DirectRetryQuota.standard(capacity = 10)
      val first = quota.tryConsume(8)
      val over  = quota.tryConsume(5)
      quota.credit(100)
      val full  = quota.tryConsume(10)
      assertTrue(first, !over, full) && assertTrue(!quota.tryConsume(1))
    }
  )

  def spec = suite("DirectInterpreter")(
    runSuite,
    retrySuite,
    batchSuite,
    interceptorSuite,
    zipParSuite,
    executorSuite,
    quotaSuite
  )
}
