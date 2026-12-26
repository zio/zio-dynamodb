---
id: direct
title: "Direct-Style Interpreter"
---

`DirectInterpreter` (module `zio-dynamodb-direct`) runs queries on the AWS SDK's blocking `DynamoDbClient` and returns
plain values: `run` returns the query's result, or throws what it fails with. There's no effect type to learn, and the
queries are the same Low-Level and High-Level ones the other interpreters run.

- **Needs JDK 21+.** A `zipPar` runs each side on a virtual thread, and interrupting a blocked call stops it promptly.
  On older JDKs it falls back to platform threads so the code still runs, but that isn't supported: an interrupted
  call isn't stopped until the HTTP client's socket timeout.
- **`run` blocks the calling thread** until DynamoDB answers. Call it from a virtual thread or a thread that may block,
  not from a compute pool such as an effect system's.
- **Scala 3 and Scala 2.13.** The module uses no Scala 3-only features.

```scala
libraryDependencies ++= Seq(
  "dev.zio" %% "zio-dynamodb-direct"                % zioDynamoDBVersion,
  "dev.zio" %% "zio-dynamodb-blocks-schema-ddbexpr" % zioDynamoDBVersion // the High-Level API, if you use it
)
```

## Running queries

```scala mdoc:compile-only
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb.DirectInterpreter
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

case class Movie(id: String, year: Int) derives Schema

object Movie extends CompanionOptics[Movie] {
  val id: Lens[Movie, String] = $(_.id)
  val year: Lens[Movie, Int]  = $(_.year)
}

val movies = Table[Movie]("movies")

def example(): Unit = {
  val client = DynamoDbClient.builder().build()
  try {
    val ddb = DirectInterpreter.fromClient(client)

    ddb.run(put(movies, Movie("m1", 1999)))
    val movie  = ddb.run(get(movies)(Movie.id.partitionKey === "m1"))  // Option[Either[DecodingError, Movie]]
    val recent = ddb.run(scan(movies, 20).filter(Movie.year > 2000)) // Page[Either[DecodingError, Movie]]
    println((movie, recent.items))
  } finally client.close()
}
```

Create the client and the interpreter once and share them: both are thread-safe, and the interpreter holds a
client-wide [retry quota](retries.md#retry-quota). `fromClient` doesn't close the client.

On Scala 2.13, use `ddb.run(query)`. `query.execute` also works, but where its result has an expected type it needs
the type spelled out, `query.execute[DirectInterpreter.Id]`, because Scala 2 can't infer `Id`.

## Errors

`run` throws what the query fails with, unwrapped: a [`DynamoDBError`](crud/index.md) (`ConditionFailed`,
`TransactionCancelled`, `QueryBuilderError`, ...) or the AWS SDK exception itself. Catch only what you handle:

```scala mdoc:compile-only
import zio.dynamodb.*
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }

case class Movie(id: String, year: Int) derives Schema

object Movie extends CompanionOptics[Movie] {
  val id: Lens[Movie, String] = $(_.id)
}

val movies = Table[Movie]("movies")

def putNew(ddb: DirectInterpreter, movie: Movie): Boolean =
  try {
    ddb.run(put(movies, movie).where(Movie.id.attributeNotExists))
    true
  } catch { case DynamoDBError.ConditionFailed(_, _) => false }
```

## Running queries in parallel

`zipPar` runs both sides at once, each on the interpreter's executor, while the calling thread waits. When one side
fails, the other is cancelled (its thread interrupted, which stops its HTTP call) and `run` throws the first failure.
Interrupting the calling thread cancels both sides.

The default executor, `DirectInterpreter.defaultExecutor`, starts a virtual thread per task. To pass your own, use
`fromClient(client, executor = ...)`. It must start each task without waiting for a free thread: on a bounded pool, a
nested `zipPar` can wait forever for a thread its own caller holds. To limit how many requests run at once, set the
HTTP client's maximum connections instead. The interpreter never shuts the executor down.

## Timeouts and cancellation

Interrupting the thread blocked in `run` ends the call with the SDK's `AbortedException`. To bound a call's time,
set `apiCallTimeout` (and `apiCallAttemptTimeout`) on the client's `overrideConfiguration`; the call then throws
`ApiCallTimeoutException`. Retry delays are `Thread.sleep`, so they wait in real time and an interrupt ends them too.

## Options

`fromClient` takes the same options as the other interpreters' `fromAsyncClient`, typed to `DirectInterpreter.Id`
(`Id[A] = A`), so hooks and policies return plain values:

| Parameter | Default | See |
|---|---|---|
| `interceptors: InterceptorConfig[Id]` | none | [Interceptor / Observability](interceptor.md) |
| `defaultRetryPolicy: Option[EffectfulRetryPolicy[Id]]` | `None` (the SDK client retries) | [Retries](retries.md) |
| `retryQuota: Option[RetryQuota[Id]]` | `Some(DirectRetryQuota.standard())` | [Retry quota](retries.md#retry-quota) |
| `defaultBatchUnprocessedRetryPolicy: Option[RetryPolicy]` | `Some(RetryPolicy.batchUnprocessedDefault)` | [Retries](retries.md) |
| `executor: ExecutorService` | `DirectInterpreter.defaultExecutor` | [above](#running-queries-in-parallel) |

The module's helpers mirror the other interpreters': `DirectRetryPolicies.fullJitter` / `.statefulCustom`,
`DirectRetryQuota.standard`, and `DirectResponseInterceptor.accumulating()` for collecting metadata in tests.

```scala mdoc:compile-only
import software.amazon.awssdk.services.dynamodb.DynamoDbClient
import zio.dynamodb.*
import zio.dynamodb.DirectInterpreter.Id

val logging: ResponseInterceptor[Id] = new ResponseInterceptor[Id] {
  def onResponse(meta: DynamoDBResponseMetadata): Unit = println(meta)
}

val ddb: DirectInterpreter =
  DirectInterpreter.fromClient(
    DynamoDbClient.builder().build(),
    InterceptorConfig[Id](response = Some(logging)),
    defaultRetryPolicy = Some(DirectRetryPolicies.fullJitter())
  )
```

## Performance

`DirectInterpreter` costs 15 to 30 times less per call than `FutureInterpreter`: a direct call is a plain method call
on the calling thread, while a `Future` call hands off between threads at each step. A `zipPar` costs about the same
in both, since both start threads for it.

| Query | `DirectInterpreter` | `FutureInterpreter` |
|---|---|---|
| `getItem` | ~150 ns | ~4.2 µs |
| `putItem` | ~200 ns | ~6.3 µs |
| conditional `updateItem` | ~650 ns | ~11 µs |
| `zipPar` of two `getItem`s | ~7.1 µs | ~8.4 µs |

These are the library's own costs, measured by `DirectStyleBench` (in the `benchmarks` module, JDK 21) on stub
clients that answer at once. A real DynamoDB call adds milliseconds of network time, the same for both, so requests
don't return sooner; each one uses less CPU.

See `examples/src/main/scala/examples/CrudWalkthroughDirect.scala` for a complete example.
