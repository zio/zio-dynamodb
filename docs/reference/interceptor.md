---
id: interceptor
title: "Interceptor / Observability"
---

`ResponseInterceptor[F]` is a callback invoked after every DynamoDB data operation completes —
the mechanism behind the "Observability" note on the [CRUD matrix](crud/index.md#observability):
the same interceptor, the same metadata shape, regardless of interpreter (ZIO, Cats Effect,
`Future`, direct) or which API level (Low-Level or High-Level) built the query.

```scala
trait ResponseInterceptor[F[_]] {
  def onResponse(meta: DynamoDBResponseMetadata): F[Unit]
}
```

`onResponse`'s effect is sequenced *before* the caller receives its result — side effects
(logging, metrics, rate limiting) are guaranteed to run, and can genuinely delay when a
sequential pipeline proceeds. DDL operations (`createTable`/`deleteTable`/`describeTable`)
produce no metadata and never invoke the interceptor.

## Attaching an interceptor

Pass it to `fromAsyncClient` wrapped in an `InterceptorConfig` — a bundle of the three
independent, optional interceptors (`response`/`retry`/`batchUnprocessedRetry`, see
[Retries](retries.md) for the latter two). Set only the field you want, named:

```scala mdoc:compile-only
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import zio._
import zio.dynamodb._

val logging: ResponseInterceptor[Task] = new ResponseInterceptor[Task] {
  def onResponse(meta: DynamoDBResponseMetadata): Task[Unit] =
    ZIO.logInfo(s"DynamoDB response: $meta")
}

val interp: ZioInterpreter =
  ZioInterpreter.fromAsyncClient(
    DynamoDbAsyncClient.builder().build(),
    InterceptorConfig(response = Some(logging))
  )
```

`CEInterpreter.fromAsyncClient`/`FutureInterpreter.fromAsyncClient` take the same
`InterceptorConfig`, typed to their own effect — `InterceptorConfig[F]` for whichever
`F[_]: cats.effect.Async` you picked for `CEInterpreter.fromAsyncClient[F]`, or
`InterceptorConfig[scala.concurrent.Future]` for `FutureInterpreter`. `DirectInterpreter.fromClient` takes an
`InterceptorConfig[DirectInterpreter.Id]`, whose hooks return plain values (see [Direct-Style Interpreter](direct.md#options)). Omitting `interceptors`
entirely (it defaults to `InterceptorConfig()`, every field `None`) runs with none attached —
no overhead, no metadata collection.

Under the hood, attaching a `response` interceptor also switches on `ReturnConsumedCapacity.TOTAL`
(and `ReturnItemCollectionMetrics.SIZE` for writes) on every request automatically — you don't
need to set those yourself for the metadata to be populated. Attaching only `retry`/`batchUnprocessedRetry`
(no `response`) doesn't enable this — those two fire from `core`'s retry loop, never through
`InterceptingAwsDynamoDB`, so there's no response-shaped metadata involved to enrich the request
for. See [Retries](retries.md) for what `retry`/`batchUnprocessedRetry` actually observe.

## What's in `DynamoDBResponseMetadata`

`DynamoDBResponseMetadata` is a sealed trait with one case class per operation
(`GetItem`/`PutItem`/`UpdateItem`/`DeleteItem`/`Query`/`Scan`/`BatchGetItem`/
`BatchWriteItem`/`TransactGetItems`/`TransactWriteItems`), each carrying:

- **`consumed: Option[ConsumedCapacity]`** (or `Chunk[ConsumedCapacity]` for batch/transact) —
  read/write capacity units, broken out by table and by any local/global secondary indexes
  involved. `None`/empty only if AWS didn't report capacity for that call.
- **`correlation: CorrelationContext`** (single-item ops only) — the primary key from the
  originating request, so a response can be tied back to what was asked for.
  `CorrelationContext.primaryKey` is `None` for `PutItem` specifically, since the key fields
  are embedded in the full item map and can't be separated without table schema knowledge.
- **`collectionMetrics: Option[ItemCollectionMetrics]`** (write ops only) — item collection
  size estimates, populated only for tables with a local secondary index.

See the scaladoc on `DynamoDBResponseMetadata`/`ConsumedCapacity`/`Capacity` for the full
field-by-field breakdown.

## Accumulating for tests

`ZioResponseInterceptor.accumulating`/`CEResponseInterceptor.accumulating`/
`FutureResponseInterceptor.accumulating` build a ready-made `Ref`-backed interceptor, and
`DirectResponseInterceptor.accumulating()` one backed by an `AtomicReference`, that collects metadata in call order, for asserting on what a test run actually reported:

```scala mdoc:compile-only
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import zio._
import zio.dynamodb._

def example =
  for {
    acc    <- ZioResponseInterceptor.accumulating
    interp  = ZioInterpreter.fromAsyncClient(
                DynamoDbAsyncClient.builder().build(),
                InterceptorConfig(response = Some(acc.interceptor))
              )
    _      <- interp.run(DynamoDBQuery.getItem("orders", PrimaryKey("orderId" -> "ord-1")))
    seen   <- acc.results
  } yield seen
```

Create a fresh interceptor per request/test to isolate metadata collection — the accumulator
is shared by any fiber holding a reference to it.

## Worked examples

The two broad interceptor shapes:

- **Stateless, per-call** — `examples/src/main/scala/examples/CapacityWarnings.scala`
  logs a warning whenever a single call's total consumed capacity crosses a threshold, built
  entirely from `DynamoDBResponseMetadata`/`ConsumedCapacity`. See
  [Examples](examples.md#capacitywarnings).
- **Stateful, accumulated across calls** —
  `examples/src/main/scala/examples/CapacityAccumulator.scala` sums consumed capacity
  across every request in a session via one `Ref`. See
  [Examples](examples.md#capacityaccumulator).
