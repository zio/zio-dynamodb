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

import software.amazon.awssdk.awscore.exception.{ AwsErrorDetails, AwsServiceException }
import software.amazon.awssdk.core.exception.{
  AbortedException,
  ApiCallAttemptTimeoutException,
  ApiCallTimeoutException,
  NonRetryableException,
  RetryableException,
  SdkClientException
}
import java.io.{ IOException, UncheckedIOException }
import java.time.{ Duration, Instant, ZoneOffset }
import java.time.format.DateTimeFormatter
import software.amazon.awssdk.http.SdkHttpResponse
import java.util.concurrent.TimeoutException
import software.amazon.awssdk.services.dynamodb.model.{
  DynamoDbException,
  InternalServerErrorException,
  ProvisionedThroughputExceededException,
  RequestLimitExceededException,
  ResourceNotFoundException
}
import zio.test._

import scala.concurrent.duration.FiniteDuration

/**
 * `AwsInterpreter.isRetryable` classifies retryability from the AWS SDK's own exception
 * types rather than [[RetryPolicy.isRetryable]]'s message-substring check. These construct the
 * real generated exception types the way an unmarshalled DynamoDB response actually would
 * (status code + `awsErrorDetails().errorCode()`, not just a message string) to prove the
 * classification matches DynamoDB's real wire shape.
 */
object AwsInterpreterRetrySpec extends ZIOSpecDefault {

  // A AwsInterpreter[DummyIO] whose client is never called — only `isRetryable` is
  // exercised — with an accessor exposing that otherwise-protected member for the tests below.
  private final class TestInterp extends AwsInterpreter[DummyIO](null) {
    private[dynamodb] def pure[A](a: A): DummyIO[A]                                     = DummyIO.succeed(a)
    private[dynamodb] def map[A, B](fa: DummyIO[A])(f: A => B): DummyIO[B]              =
      DummyIO(() => f(fa.unsafeRun()))
    private[dynamodb] def flatMap[A, B](fa: DummyIO[A])(f: A => DummyIO[B]): DummyIO[B] =
      DummyIO(() => f(fa.unsafeRun()).unsafeRun())
    protected def product[A, B](fa: DummyIO[A], fb: DummyIO[B]): DummyIO[(A, B)]        =
      DummyIO(() => (fa.unsafeRun(), fb.unsafeRun()))
    protected def productPar[A, B](fa: DummyIO[A], fb: DummyIO[B]): DummyIO[(A, B)]     =
      DummyIO(() => (fa.unsafeRun(), fb.unsafeRun()))
    protected def fail[A](e: DynamoDBError): DummyIO[A]                                 =
      DummyIO(() => throw e)
    private[dynamodb] def sleep(d: FiniteDuration): DummyIO[Unit]                       = DummyIO.succeed(())
    private[dynamodb] def attempt[A](fa: DummyIO[A]): DummyIO[Either[Throwable, A]]     =
      DummyIO(() => scala.util.Try(fa.unsafeRun()).toEither)
    private[dynamodb] def raiseError[A](t: Throwable): DummyIO[A]                       = DummyIO(() => throw t)

    def exposedIsRetryable: Throwable => Boolean = isRetryable
  }

  // A 403 signature error as the SDK unmarshals one: error code, the response with DynamoDB's Date header, and the
  // client's own clock skew at the time (none here).
  private def signatureError(serverTime: Instant): AwsServiceException = {
    val date     = DateTimeFormatter.RFC_1123_DATE_TIME.format(serverTime.atZone(ZoneOffset.UTC))
    val response = SdkHttpResponse.builder().statusCode(403).putHeader("Date", date).build()
    val details  = AwsErrorDetails.builder().errorCode("InvalidSignatureException").sdkHttpResponse(response).build()
    DynamoDbException
      .builder()
      .awsErrorDetails(details)
      .statusCode(403)
      .clockSkew(Duration.ZERO)
      .build()
  }

  // An SdkClientException as the SDK builds one: a message and the underlying failure as its cause.
  private def clientError(message: String, cause: Throwable): SdkClientException =
    SdkClientException.builder().message(message).cause(cause).build()

  private val retryable: Throwable => Boolean = new TestInterp().exposedIsRetryable

  private def withErrorCode(errorCode: String, statusCode: Int) =
    AwsErrorDetails.builder().errorCode(errorCode).build() -> statusCode

  def spec = suite("AwsInterpreter.isRetryable")(
    suite("throttling — recognized via the SDK's error-code check, matching DynamoDB's real 400 responses")(
      test("ProvisionedThroughputExceededException is retryable") {
        val (details, status) = withErrorCode("ProvisionedThroughputExceededException", 400)
        val e                 =
          ProvisionedThroughputExceededException.builder().awsErrorDetails(details).statusCode(status).build()
        assertTrue(retryable(e))
      },
      test("RequestLimitExceededException is retryable") {
        val (details, status) = withErrorCode("RequestLimitExceeded", 400)
        val e                 = RequestLimitExceededException.builder().awsErrorDetails(details).statusCode(status).build()
        assertTrue(retryable(e))
      },
      test("a generic ThrottlingException error code is retryable regardless of exception subtype") {
        val (details, status) = withErrorCode("ThrottlingException", 400)
        val e                 = InternalServerErrorException.builder().awsErrorDetails(details).statusCode(status).build()
        assertTrue(retryable(e))
      }
    ),
    suite("5xx — transient server-side failures")(
      test("500 Internal Server Error is retryable") {
        assertTrue(retryable(InternalServerErrorException.builder().statusCode(500).build()))
      },
      test("503 Service Unavailable is retryable") {
        assertTrue(retryable(InternalServerErrorException.builder().statusCode(503).build()))
      }
    ),
    suite("not retryable")(
      test("ResourceNotFoundException (a real, permanent 400) is not retryable") {
        val (details, status) = withErrorCode("ResourceNotFoundException", 400)
        val e                 = ResourceNotFoundException.builder().awsErrorDetails(details).statusCode(status).build()
        assertTrue(!retryable(e))
      }
    ),
    suite("clock skew - retried, since the SDK corrects the client's clock on the failed attempt")(
      test("RequestTimeTooSkewed, RequestExpired and RequestInTheFuture are retryable") {
        def skewed(code: String) = {
          val (details, status) = withErrorCode(code, 400)
          DynamoDbException.builder().awsErrorDetails(details).statusCode(status).build()
        }
        assertTrue(
          retryable(skewed("RequestTimeTooSkewed")),
          retryable(skewed("RequestExpired")),
          retryable(skewed("RequestInTheFuture"))
        )
      },
      test("InvalidSignatureException is retryable when DynamoDB's clock differs from the client's") {
        assertTrue(retryable(signatureError(serverTime = Instant.now().plus(Duration.ofHours(1)))))
      },
      test("InvalidSignatureException is not retryable when the clocks agree (a real signing failure)") {
        assertTrue(!retryable(signatureError(serverTime = Instant.now())))
      }
    ),
    suite("SdkClientException - retried only for an I/O failure or an attempt timeout, as the SDK's own retry does")(
      test("connection refused (an IOException cause) is retryable") {
        val e = clientError(
          "Unable to execute HTTP request: Connection refused",
          new java.net.ConnectException("Connection refused")
        )
        assertTrue(retryable(e))
      },
      test("a read timeout (IOException cause, itself with a non-I/O cause) is retryable") {
        val e = clientError(
          "Unable to execute HTTP request: Read timed out",
          new IOException("Read timed out", new RuntimeException("netty"))
        )
        assertTrue(retryable(e))
      },
      test("an UncheckedIOException cause, a RetryableException and an attempt timeout are retryable") {
        assertTrue(
          retryable(clientError("Unable to unmarshall response", new UncheckedIOException(new IOException("reset")))),
          retryable(RetryableException.create("retry me")),
          retryable(ApiCallAttemptTimeoutException.builder().message("attempt timed out").build())
        )
      },
      test("the caller's whole-call timeout is not retryable") {
        assertTrue(!retryable(ApiCallTimeoutException.builder().message("Client execution did not complete").build()))
      },
      test("an interrupted call is not retryable") {
        assertTrue(!retryable(AbortedException.builder().message("Thread was interrupted").build()))
      },
      test("a connection-pool acquire timeout (no I/O cause) is not retryable") {
        val e = clientError(
          "Unable to execute HTTP request: Acquire operation took longer than the configured maximum time",
          new Throwable(
            "Acquire operation took longer",
            new TimeoutException("Acquire operation took longer than 300 milliseconds.")
          )
        )
        assertTrue(!retryable(e))
      },
      test("a configuration error with no cause (e.g. missing credentials) is not retryable") {
        assertTrue(!retryable(SdkClientException.create("Unable to load credentials from any of the providers")))
      },
      test("a NonRetryableException is not retryable, even with an I/O cause") {
        val e = NonRetryableException.builder().message("invalid request").cause(new IOException("reset")).build()
        assertTrue(!retryable(e))
      },
      test("an interrupted call or a whole-call timeout is not retryable even with an I/O cause") {
        val aborted =
          AbortedException.builder().message("interrupted").cause(new java.io.InterruptedIOException("read")).build()
        val timeout =
          ApiCallTimeoutException.builder().message("call timed out").cause(new IOException("reset")).build()
        assertTrue(!retryable(aborted), !retryable(timeout))
      },
      test("an interrupt or a call timeout nested under a plain SdkClientException is not retryable") {
        val nestedAbort   = clientError(
          "Unable to execute HTTP request",
          AbortedException.builder().message("interrupted").cause(new java.io.InterruptedIOException("read")).build()
        )
        val nestedTimeout = clientError(
          "Unable to execute HTTP request",
          ApiCallTimeoutException.builder().message("call timed out").cause(new IOException("reset")).build()
        )
        assertTrue(!retryable(nestedAbort), !retryable(nestedTimeout))
      },
      test("an interrupted I/O call (ClosedByInterruptException, a plain InterruptedIOException) is not retryable") {
        val closed      = clientError("Unable to execute HTTP request", new java.nio.channels.ClosedByInterruptException())
        val closedBelow = clientError(
          "Unable to execute HTTP request",
          new IOException("read failed", new java.nio.channels.ClosedByInterruptException())
        )
        val interrupted =
          clientError("Unable to execute HTTP request", new java.io.InterruptedIOException("interrupted"))
        assertTrue(!retryable(closed), !retryable(closedBelow), !retryable(interrupted))
      },
      test("a socket read timeout (an InterruptedIOException subclass) is still retryable") {
        assertTrue(
          retryable(
            clientError("Unable to execute HTTP request", new java.net.SocketTimeoutException("Read timed out"))
          )
        )
      },
      test("an I/O cause is found however deep in the chain") {
        val deep = (1 to 15).foldLeft[Throwable](new IOException("reset"))((cause, n) =>
          new RuntimeException(s"wrapper $n", cause)
        )
        assertTrue(retryable(clientError("Unable to execute HTTP request", deep)))
      },
      test("a cycle in the cause chain ends the search instead of looping") {
        val a = new RuntimeException("a")
        val b = new RuntimeException("b", a)
        a.initCause(b)
        assertTrue(!retryable(clientError("cyclic", a)))
      }
    ),
    suite("non-AwsServiceException — falls back to RetryPolicy.isRetryable")(
      test("a plain throwable whose message matches the substring predicate is still retryable") {
        assertTrue(retryable(new RuntimeException("ThrottlingException")))
      },
      test("a plain throwable with no matching substring is not retryable") {
        assertTrue(!retryable(new RuntimeException("boom")))
      }
    )
  )
}
