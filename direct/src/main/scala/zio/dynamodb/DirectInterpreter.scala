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

import java.util.concurrent.{ Callable, ExecutionException, ExecutorService, Executors, ThreadFactory }
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import software.amazon.awssdk.services.dynamodb.model._
import zio.blocks.chunk.Chunk

/**
 * Runs queries on the calling thread with the AWS SDK's blocking `DynamoDbClient`: `run` returns the result, or throws
 * the [[DynamoDBError]] or AWS SDK exception the query fails with. A `zipPar` runs its right side on the interpreter's
 * executor (see [[DirectInterpreter.defaultExecutor]]).
 *
 * Needs JDK 21+ (virtual threads). On older JDKs it falls back to platform threads, so it builds and runs, but that
 * isn't supported: an interrupted call isn't stopped until the HTTP client's socket timeout.
 */
final class DirectInterpreter private (underlying: BlockingInterpreter) extends Interpreter[DirectInterpreter.Id] {
  def run[Out](query: DynamoDBQuery[_, Out]): Out = underlying.run(query)()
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

  // Looked up reflectively so the module builds on JDK 17. JDK 19 and 20 have the method as a preview feature, where
  // calling it throws unless the JVM runs with --enable-preview; any failure falls back to platform threads.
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
   * @param executor runs the right side of each `zipPar`. It must start each task without waiting for a free thread,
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
    val client = interceptors.response.fold(base)(i => new InterceptingAwsDynamoDB[Function0](base, delayed(i), ops))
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

  private val ops = new EffectOps[Function0] {
    def map[A, B](fa: () => A)(f: A => B): () => B           = () => f(fa())
    def flatMap[A, B](fa: () => A)(f: A => () => B): () => B = () => f(fa())()
  }

  // The user's hooks and policies return plain values; the interpreter needs them as calls it can sequence.

  private def delayed(i: ResponseInterceptor[Id]): ResponseInterceptor[Function0] =
    new ResponseInterceptor[Function0] {
      def onResponse(meta: DynamoDBResponseMetadata): () => Unit = () => i.onResponse(meta)
    }

  private def delayed(i: RetryInterceptor[Id]): RetryInterceptor[Function0] =
    new RetryInterceptor[Function0] {
      def onRetry(meta: DynamoDBRetryMetadata, error: Throwable, attempt: Int): () => Unit =
        () => i.onRetry(meta, error, attempt)
    }

  private def delayed(i: BatchUnprocessedRetryInterceptor[Id]): BatchUnprocessedRetryInterceptor[Function0] =
    new BatchUnprocessedRetryInterceptor[Function0] {
      def onUnprocessedKeysRetry(unprocessedKeys: Map[String, Chunk[PrimaryKey]], attempt: Int): () => Unit =
        () => i.onUnprocessedKeysRetry(unprocessedKeys, attempt)
      def onUnprocessedItemsRetry(
        unprocessedPuts: Map[String, Chunk[Item]],
        unprocessedDeletes: Map[String, Chunk[PrimaryKey]],
        attempt: Int
      ): () => Unit                                                                                         =
        () => i.onUnprocessedItemsRetry(unprocessedPuts, unprocessedDeletes, attempt)
    }

  private def delayed(q: RetryQuota[Id]): RetryQuota[Function0] =
    new RetryQuota[Function0] {
      def tryConsume(cost: Int): () => Boolean = () => q.tryConsume(cost)
      def credit(amount: Int): () => Unit      = () => q.credit(amount)
    }

  private def delayed(p: EffectfulRetryPolicy[Id]): EffectfulRetryPolicy[Function0] =
    new EffectfulRetryPolicy[Function0] {
      def newAttempt(): () => EffectfulRetryPolicy.Attempt[Function0] =
        () => {
          val attempt = p.newAttempt()
          new EffectfulRetryPolicy.Attempt[Function0] {
            def nextDelay(n: Int): () => Option[FiniteDuration] = () => attempt.nextDelay(n)
          }
        }
    }

  private def blocking(c: DynamoDbClient): AwsDynamoDB[Function0] =
    new AwsDynamoDB[Function0] {
      def getItem(req: GetItemRequest): () => GetItemResponse                                  = () => c.getItem(req)
      def putItem(req: PutItemRequest): () => PutItemResponse                                  = () => c.putItem(req)
      def updateItem(req: UpdateItemRequest): () => UpdateItemResponse                         = () => c.updateItem(req)
      def deleteItem(req: DeleteItemRequest): () => DeleteItemResponse                         = () => c.deleteItem(req)
      def batchGetItem(req: BatchGetItemRequest): () => BatchGetItemResponse                   = () => c.batchGetItem(req)
      def batchWriteItem(req: BatchWriteItemRequest): () => BatchWriteItemResponse             = () => c.batchWriteItem(req)
      def query(req: QueryRequest): () => QueryResponse                                        = () => c.query(req)
      def scan(req: ScanRequest): () => ScanResponse                                           = () => c.scan(req)
      def createTable(req: CreateTableRequest): () => CreateTableResponse                      = () => c.createTable(req)
      def deleteTable(req: DeleteTableRequest): () => DeleteTableResponse                      = () => c.deleteTable(req)
      def describeTable(req: DescribeTableRequest): () => DescribeTableResponse                = () => c.describeTable(req)
      def transactGetItems(req: TransactGetItemsRequest): () => TransactGetItemsResponse       =
        () => c.transactGetItems(req)
      def transactWriteItems(req: TransactWriteItemsRequest): () => TransactWriteItemsResponse =
        () => c.transactWriteItems(req)
    }
}

// F[A] is a call that hasn't run yet, not A itself: `attempt` and `productPar` take their arguments by value, so with
// F[A] = A an error would be thrown before `attempt` could catch it, a retry couldn't re-run the call, and `zipPar`
// would run one side after the other.
private[dynamodb] final class BlockingInterpreter(
  client: AwsDynamoDB[Function0],
  executor: ExecutorService,
  override protected val defaultRetryPolicy: Option[EffectfulRetryPolicy[Function0]],
  override protected val retryInterceptor: Option[RetryInterceptor[Function0]],
  override protected val batchUnprocessedRetryInterceptor: Option[BatchUnprocessedRetryInterceptor[Function0]],
  override protected val retryQuota: Option[RetryQuota[Function0]],
  override protected val defaultBatchUnprocessedRetryPolicy: Option[RetryPolicy]
) extends AwsInterpreter[Function0](client) {

  private[dynamodb] def pure[A](a: A): () => A                               = () => a
  private[dynamodb] def map[A, B](fa: () => A)(f: A => B): () => B           = () => f(fa())
  private[dynamodb] def flatMap[A, B](fa: () => A)(f: A => () => B): () => B = () => f(fa())()
  protected def product[A, B](fa: () => A, fb: () => B): () => (A, B)        = () => (fa(), fb())
  protected def fail[A](e: DynamoDBError): () => A                           = () => throw e
  private[dynamodb] def raiseError[A](t: Throwable): () => A                 = () => throw t
  private[dynamodb] def sleep(d: FiniteDuration): () => Unit                 = () => Thread.sleep(d.toMillis)
  private[dynamodb] def attempt[A](fa: () => A): () => Either[Throwable, A]  =
    () =>
      try Right(fa())
      catch { case NonFatal(t) => Left(t) }

  // The left side runs on the calling thread and the right side on the executor. If the left side fails, or the
  // calling thread is interrupted while waiting, the right side is cancelled (interrupted, if it's running). The
  // first failure is rethrown as it was thrown, not wrapped in an ExecutionException.
  protected def productPar[A, B](fa: () => A, fb: () => B): () => (A, B) =
    () => {
      val right = executor.submit(new Callable[B] { def call(): B = fb() })
      val a     =
        try fa()
        catch {
          case t: Throwable =>
            right.cancel(true)
            throw t
        }
      val b     =
        try right.get()
        catch {
          case e: ExecutionException if e.getCause ne null => throw e.getCause
          case e: InterruptedException                     =>
            right.cancel(true)
            throw e
        }
      (a, b)
    }
}
