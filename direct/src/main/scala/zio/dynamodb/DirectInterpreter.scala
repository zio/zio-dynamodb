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

import java.util.concurrent.{
  Callable,
  ExecutionException,
  ExecutorCompletionService,
  ExecutorService,
  Executors,
  ThreadFactory
}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model._
import zio.blocks.chunk.Chunk

/**
 * Runs queries on the calling thread with the AWS SDK's blocking `DynamoDbClient`: `run` returns the result, or throws
 * the [[DynamoDBError]] or AWS SDK exception the query fails with. A `zipPar` runs both sides on the interpreter's
 * executor (see [[DirectInterpreter.defaultExecutor]]); when one side fails, the other is cancelled.
 *
 * Needs JDK 21+ (virtual threads). On older JDKs it falls back to platform threads, so it still runs, but that isn't
 * supported: an interrupted call isn't stopped until the HTTP client's socket timeout.
 */
final class DirectInterpreter private (underlying: BlockingInterpreter) extends Interpreter[DirectInterpreter.Id] {
  def run[Out](query: DynamoDBQuery[_, Out]): Out = Delayed.run(underlying.run(query))
}

object DirectInterpreter {
  type Id[A] = A

  /**
   * Virtual threads, shared by every interpreter that doesn't pass its own executor. A call blocked on a virtual thread
   * stops promptly when interrupted. Before JDK 21 this is a cached pool of daemon platform threads instead (see
   * [[DirectInterpreter]]).
   */
  lazy val defaultExecutor: ExecutorService =
    executorOr(() =>
      classOf[Executors]
        .getMethod("newVirtualThreadPerTaskExecutor")
        .invoke(null)
        .asInstanceOf[ExecutorService]
    )

  // Looked up reflectively because the project builds and tests on JDK 17 (CI's lowest leg, where the shared `it`
  // suites run this interpreter too). That is the only reason for the fallback: users need JDK 21+ (see
  // DirectInterpreter). JDK 19 and 20 have the method as a preview feature, where calling it throws unless the JVM
  // runs with --enable-preview; any failure falls back to platform threads.
  private[dynamodb] def executorOr(virtualThreads: () => ExecutorService): ExecutorService =
    try virtualThreads()
    catch { case NonFatal(_) => platformThreads() }

  private def platformThreads(): ExecutorService = {
    val count = new AtomicInteger(0)
    Executors.newCachedThreadPool(new ThreadFactory {
      def newThread(r: Runnable): Thread = {
        val t = new Thread(r, s"zio-dynamodb-direct-${count.incrementAndGet()}")
        t.setDaemon(true)
        t
      }
    })
  }

  /**
   * Builds an interpreter on `sdkClient`.
   *
   * @param interceptors optional response, retry and batch-unprocessed hooks; set only those you
   * need, e.g. `InterceptorConfig[Id](retry = Some(myRetryInterceptor))`.
   * @param defaultRetryPolicy the retry policy for calls that don't set `.withRetryPolicy`. Off by
   * default, because the AWS SDK client already retries; `docs/reference/retries.md` describes the
   * pairing to use instead. Never applied to `updateItem`.
   * @param retryQuota a client-wide limit on retries, on by default; `None` turns it off. It can only
   * reduce retries, never add any.
   * @param defaultBatchUnprocessedRetryPolicy resubmits a batch's unprocessed keys / items for calls
   * that don't set `.withBatchUnprocessedRetryPolicy`. On by default; `None` returns `Incomplete`
   * instead. Independent of `defaultRetryPolicy`.
   * @param executor runs both sides of each `zipPar`. It must start each task without waiting for a free thread,
   * as the default does: on a bounded pool, a nested `zipPar` can wait forever for a thread its own caller holds. To
   * limit how many requests run at once, set the HTTP client's maximum connections instead. Not shut down by the
   * interpreter.
   */
  def fromClient(
    sdkClient: DynamoDbClient,
    interceptors: InterceptorConfig[Id] = InterceptorConfig[Id](),
    defaultRetryPolicy: Option[EffectfulRetryPolicy[Id]] = None,
    retryQuota: Option[RetryQuota[Id]] = Some(DirectRetryQuota.standard()),
    defaultBatchUnprocessedRetryPolicy: Option[RetryPolicy] = Some(RetryPolicy.batchUnprocessedDefault),
    executor: ExecutorService = defaultExecutor
  ): DirectInterpreter = {
    val base   = blocking(sdkClient)
    val client = interceptors.response.fold(base)(i => new InterceptingAwsDynamoDB[Delayed](base, delayed(i), ops))
    new DirectInterpreter(
      new BlockingInterpreter(
        client,
        executor,
        defaultRetryPolicy.map(delayed(_)),
        interceptors.retry.map(delayed(_)),
        interceptors.batchUnprocessedRetry.map(delayed(_)),
        retryQuota.map(delayed(_)),
        defaultBatchUnprocessedRetryPolicy
      )
    )
  }

  private val ops = new EffectOps[Delayed] {
    def map[A, B](fa: Delayed[A])(f: A => B): Delayed[B]              = new Delayed.Map(fa, f)
    def flatMap[A, B](fa: Delayed[A])(f: A => Delayed[B]): Delayed[B] = new Delayed.FlatMap(fa, f)
  }

  private def suspend[A](thunk: => A): Delayed[A] = new Delayed.Suspend(() => thunk)

  // The user's hooks and policies return plain values; the interpreter needs them as steps it can sequence.

  private def delayed(i: ResponseInterceptor[Id]): ResponseInterceptor[Delayed] =
    new ResponseInterceptor[Delayed] {
      def onResponse(meta: DynamoDBResponseMetadata): Delayed[Unit] = suspend(i.onResponse(meta))
    }

  private def delayed(i: RetryInterceptor[Id]): RetryInterceptor[Delayed] =
    new RetryInterceptor[Delayed] {
      def onRetry(meta: DynamoDBRetryMetadata, error: Throwable, attempt: Int): Delayed[Unit] =
        suspend(i.onRetry(meta, error, attempt))
    }

  private def delayed(i: BatchUnprocessedRetryInterceptor[Id]): BatchUnprocessedRetryInterceptor[Delayed] =
    new BatchUnprocessedRetryInterceptor[Delayed] {
      def onUnprocessedKeysRetry(unprocessedKeys: Map[String, Chunk[PrimaryKey]], attempt: Int): Delayed[Unit] =
        suspend(i.onUnprocessedKeysRetry(unprocessedKeys, attempt))
      def onUnprocessedItemsRetry(
        unprocessedPuts: Map[String, Chunk[Item]],
        unprocessedDeletes: Map[String, Chunk[PrimaryKey]],
        attempt: Int
      ): Delayed[Unit]                                                                                         =
        suspend(i.onUnprocessedItemsRetry(unprocessedPuts, unprocessedDeletes, attempt))
    }

  private def delayed(q: RetryQuota[Id]): RetryQuota[Delayed] =
    new RetryQuota[Delayed] {
      def tryConsume(cost: Int): Delayed[Boolean] = suspend(q.tryConsume(cost))
      def credit(amount: Int): Delayed[Unit]      = suspend(q.credit(amount))
    }

  private def delayed(p: EffectfulRetryPolicy[Id]): EffectfulRetryPolicy[Delayed] =
    new EffectfulRetryPolicy[Delayed] {
      def newAttempt(): Delayed[EffectfulRetryPolicy.Attempt[Delayed]] =
        suspend {
          val attempt = p.newAttempt()
          new EffectfulRetryPolicy.Attempt[Delayed] {
            def nextDelay(n: Int): Delayed[Option[FiniteDuration]] = suspend(attempt.nextDelay(n))
          }
        }
    }

  private def blocking(c: DynamoDbClient): AwsDynamoDB[Delayed] =
    new AwsDynamoDB[Delayed] {
      def getItem(req: GetItemRequest): Delayed[GetItemResponse]                                  = suspend(c.getItem(req))
      def putItem(req: PutItemRequest): Delayed[PutItemResponse]                                  = suspend(c.putItem(req))
      def updateItem(req: UpdateItemRequest): Delayed[UpdateItemResponse]                         = suspend(c.updateItem(req))
      def deleteItem(req: DeleteItemRequest): Delayed[DeleteItemResponse]                         = suspend(c.deleteItem(req))
      def batchGetItem(req: BatchGetItemRequest): Delayed[BatchGetItemResponse]                   = suspend(c.batchGetItem(req))
      def batchWriteItem(req: BatchWriteItemRequest): Delayed[BatchWriteItemResponse]             = suspend(c.batchWriteItem(req))
      def query(req: QueryRequest): Delayed[QueryResponse]                                        = suspend(c.query(req))
      def scan(req: ScanRequest): Delayed[ScanResponse]                                           = suspend(c.scan(req))
      def createTable(req: CreateTableRequest): Delayed[CreateTableResponse]                      = suspend(c.createTable(req))
      def deleteTable(req: DeleteTableRequest): Delayed[DeleteTableResponse]                      = suspend(c.deleteTable(req))
      def describeTable(req: DescribeTableRequest): Delayed[DescribeTableResponse]                = suspend(c.describeTable(req))
      def transactGetItems(req: TransactGetItemsRequest): Delayed[TransactGetItemsResponse]       = suspend(
        c.transactGetItems(req)
      )
      def transactWriteItems(req: TransactWriteItemsRequest): Delayed[TransactWriteItemsResponse] = suspend(
        c.transactWriteItems(req)
      )
    }
}

// F is `Delayed`: a call that hasn't run yet, not A itself. `attempt` and `productPar` take their arguments by value, so
// with F[A] = A an error would be thrown before `attempt` could catch it, a retry couldn't re-run the call, and `zipPar`
// would run one side after the other.
private[dynamodb] final class BlockingInterpreter(
  client: AwsDynamoDB[Delayed],
  executor: ExecutorService,
  override protected val defaultRetryPolicy: Option[EffectfulRetryPolicy[Delayed]],
  override protected val retryInterceptor: Option[RetryInterceptor[Delayed]],
  override protected val batchUnprocessedRetryInterceptor: Option[BatchUnprocessedRetryInterceptor[Delayed]],
  override protected val retryQuota: Option[RetryQuota[Delayed]],
  override protected val defaultBatchUnprocessedRetryPolicy: Option[RetryPolicy]
) extends AwsInterpreter[Delayed](client) {

  private[dynamodb] def pure[A](a: A): Delayed[A]                                     = new Delayed.Pure(a)
  private[dynamodb] def map[A, B](fa: Delayed[A])(f: A => B): Delayed[B]              = new Delayed.Map(fa, f)
  private[dynamodb] def flatMap[A, B](fa: Delayed[A])(f: A => Delayed[B]): Delayed[B] = new Delayed.FlatMap(fa, f)
  protected def product[A, B](fa: Delayed[A], fb: Delayed[B]): Delayed[(A, B)]        =
    new Delayed.FlatMap(fa, (a: A) => new Delayed.Map(fb, (b: B) => (a, b)))
  protected def fail[A](e: DynamoDBError): Delayed[A]                                 = new Delayed.Fail(e)
  private[dynamodb] def raiseError[A](t: Throwable): Delayed[A]                       = new Delayed.Fail(t)
  private[dynamodb] def sleep(d: FiniteDuration): Delayed[Unit]                       =
    new Delayed.Suspend(() => Thread.sleep(d.toMillis))
  private[dynamodb] def attempt[A](fa: Delayed[A]): Delayed[Either[Throwable, A]]     = new Delayed.Attempt(fa)

  // Both sides run on the executor while the calling thread waits. When either side fails, or the calling thread is
  // interrupted while waiting, the other side is cancelled (interrupted, if it's running) and the failure is rethrown
  // as it was thrown, not wrapped in an ExecutionException.
  protected def productPar[A, B](fa: Delayed[A], fb: Delayed[B]): Delayed[(A, B)] =
    new Delayed.Suspend(() => {
      val finished = new ExecutorCompletionService[Any](executor)
      val left     = finished.submit(new Callable[Any] { def call(): Any = Delayed.run(fa) })
      val right    =
        try finished.submit(new Callable[Any] { def call(): Any = Delayed.run(fb) })
        catch {
          case t: Throwable =>
            left.cancel(true)
            throw t
        }
      try {
        finished.take().get() // whichever side finishes first; throws if it failed
        finished.take().get()
        (left.get().asInstanceOf[A], right.get().asInstanceOf[B])
      } catch {
        case t: Throwable =>
          left.cancel(true)
          right.cancel(true)
          t match {
            case e: ExecutionException if e.getCause ne null => throw e.getCause
            case other                                       => throw other
          }
      }
    })
}
