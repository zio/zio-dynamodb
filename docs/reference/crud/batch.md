---
id: batch
title: "Batch Operations"
---

AWS reference: [`BatchGetItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchGetItem.html),
[`BatchWriteItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html).

## Retry behavior

AWS's batch APIs cap out at 100 keys (`BatchGetItem`) / 25 writes (`BatchWriteItem`) per call
and can return **unprocessed** items — ones DynamoDB didn't get to (throttling, internal
capacity limits) — separately from ones it handled. `DynamoDBQuery.batchGetItem`/
`batchWriteItem` go through two independent retry loops, each with its own attachment point:
effect-level (`.withRetryPolicy`, throttling/network errors on a given attempt) and
batch unprocessed (`.withBatchUnprocessedRetryPolicy`, re-submitting unprocessed keys/items from a
successful response). Each knob governs only its own loop. Unprocessed keys/items are
resubmitted by default — the interpreter's `defaultBatchUnprocessedRetryPolicy` is
`RetryPolicy.fullJitter` with a 100 ms base unless set otherwise in `fromAsyncClient` (`None` turns it
off); `.withBatchUnprocessedRetryPolicy(...)` overrides it per call. See
[Retries: batch operations](../retries.md#batch-operations-two-independent-loops) for why that
split exists — in short, the batch unprocessed retry, unlike the effect-level one, is safe to use
even with the SDK client's own retries left on.

## Item settings

AWS takes capacity and item collection metrics only for the whole batch: an entry in a batch write
is just an item (put) or a key (delete), and a batch get lists keys per table. So set `.capacity`,
`.metrics` and `.withRetryPolicy` on the batch. The same settings on an individual write fail the batch
with a `DynamoDBError.QueryBuilderError` holding an `UnsupportedRequestParameter` problem for each such item
when it runs, before any request is sent; on an individual get they don't compile (see below).

A get's `.consistency(ConsistencyMode.Strong)` is sent as AWS's per-table `ConsistentRead`, so every
get on a table must ask for the same consistency; gets on one table that differ fail the batch with an
`UnbatchableQuery` problem.

A `batchGetItem` callback returns a plain `getItem`, optionally with `.consistency`; anything else doesn't
compile - a mapped get, another request parameter such as `.capacity`, or a High-Level `get`, whose decoded
result a batch of raw items can't keep.

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*

def strongReads(personIds: List[String])(implicit interp: Interpreter[zio.Task]) =
  DynamoDBQuery
    .batchGetItem(personIds)(id =>
      DynamoDBQuery.getItem("customers", PrimaryKey("customerId" -> id)).consistency(ConsistencyMode.Strong)
    )
    .execute
```

## Building a batch

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*
import scala.concurrent.duration.DurationInt

case class Person(id: String, name: String)

val people    = List(Person("alice", "Alice"), Person("bob", "Bob"), Person("carol", "Carol"))
val personIds = people.map(_.id)

def getExample(implicit interp: Interpreter[zio.Task]) =
  DynamoDBQuery
    .batchGetItem(personIds)(id => DynamoDBQuery.GetItem("customers", PrimaryKey("customerId" -> id)))
    .withRetryPolicy(RetryPolicy.ExponentialBackoff(maxRetries = 5, initialDelay = 50.millis))
    .execute

def writeExample(implicit interp: Interpreter[zio.Task]) =
  DynamoDBQuery
    .batchWriteItem(people)(person =>
      DynamoDBQuery.putItem("customers", Item("customerId" -> person.id, "active" -> true))
    )
    .withRetryPolicy(RetryPolicy.NoRetry)
    .execute
```

`batchGetItem`/`batchWriteItem` fold an `Iterable[A]` into one batch query, one `GetItem`/
`Write` per element. `withRetryPolicy` is optional — it retries failed requests and, when
omitted, falls back to the interpreter's `defaultRetryPolicy`, which is `None` (no retry)
unless the interpreter was constructed with one. It doesn't affect resubmission of unprocessed
keys/items. See [Retries](../retries.md).

## batchGetItem

Running a `BatchGetItem` query produces a `Batch.GetResult`: the items read, per table, plus a
`BatchOutcome` saying how the batch ended. `Incomplete`/`Failed` are successful effect outcomes
carrying AWS's partial-failure detail as data, not raised errors, so you match on the outcome
rather than parse an exception:

```scala
final case class GetResult(
  items: Map[String, Chunk[Item]],                         // what was read, whatever the outcome
  outcome: BatchOutcome[Map[String, BatchGetItem.TableGet]] // leftover keys, per table
)

sealed trait BatchOutcome[+Leftovers]
object BatchOutcome {
  case object Complete extends BatchOutcome[Nothing]
  final case class Incomplete[+Leftovers](unprocessed: Leftovers) extends BatchOutcome[Leftovers]
  final case class Failed[+Leftovers](cause: Throwable, outstanding: Leftovers, unprocessedRetries: Int, errorRetries: Int)
      extends BatchOutcome[Leftovers]
}
```

`items` holds every item read, including those read before an `Incomplete` or `Failed` ending; a
key with no item in the table has no entry.

- **`Complete`** — every requested key was retrieved (or confirmed absent); nothing left over.
- **`Incomplete`** — the retry policy ran out with keys still unprocessed. This is not a
  failure: every AWS call that did happen succeeded, DynamoDB simply kept returning leftovers
  (throttling, internal capacity) faster than the policy retried. `unprocessed` holds the keys
  still to read, with each table's projection and consistency.
- **`Failed`** — an effect-level failure (throttling exception, network error) survived every
  effect-level retry. `outstanding` holds the keys not yet read when it failed;
  `unprocessedRetries` (resubmissions of leftovers) and `errorRetries` (retries after errors in the
  submission that failed) tell you how far the batch got before giving up.

## batchWriteItem

`batchWriteItem` mirrors `batchGetItem`, with `Batch.WriteResult` in place of `Batch.GetResult`. A
write returns nothing, so the result is only the outcome:

```scala
final case class WriteResult(outcome: BatchOutcome[Map[String, Chunk[BatchWriteItem.Write]]])
```

Same three outcomes, same meaning — the leftovers are a table → pending put/delete map. On `Failed`,
`outstanding` writes are not confirmed rather than known to be unwritten: a request that timed out
may still have been applied. Puts and deletes are idempotent, so sending them again is safe.

## Batch and the High-Level API

There's no schema-derived `batch`/`batchGet` in `DdbExprApi`/`dsl` — the batch call itself is
Low-Level only, though its writes can be High-Level (below).
`batchGetItem`/`batchWriteItem`, `RetryPolicy`, and `Batch.GetResult`/`Batch.WriteResult` are
the building blocks for whatever you need on top. See
[`ZIOBatchStreamingUtils.batchGetItems`](../examples.md) in the `examples` module for a worked
example: batching a stream of keys, running each batch with a retry policy, and turning
`Incomplete`/`Failed` into log output rather than a fatal error.

To type the raw `Item`s that come back from a `Batch.GetResult`, call `Table#decode` /
`Table#encode` on the same `Table` value you use for High-Level `get`/`put`. That reuses the
table's configured, cached codec, so the hand-rolled path stays consistent with the rest of
your High-Level code instead of re-deriving a codec by hand.

To write models in a batch, use the High-Level `put` / `deleteFrom` as the batch's items. Each write
goes through the table's codec, so renamed fields and key attributes match what `get` reads - a
hand-written `PrimaryKey("orderId" -> ...)` for a renamed key would delete nothing, and DynamoDB
reports that as a success. Only plain writes are accepted: `.where`, `.returning` and `update` don't
compile in a batch, just as with Low-Level `putItem` / `deleteItem` (which still work, and mix with
High-Level writes). A write that fails to encode fails the batch when it runs. The batch itself stays
Low-Level: it executes to a `Batch.WriteResult`, and what to do with `Incomplete` is your call.

```scala mdoc:compile-only
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb._
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

case class Order(customerId: String, orderId: String, total: Double)
object Order extends CompanionOptics[Order] {
  given schema: Schema[Order]         = Schema.derived
  val customerId: Lens[Order, String] = $(_.customerId)
  val orderId: Lens[Order, String]    = $(_.orderId)
}

val table     = Table[Order]("orders")
val newOrders = List(Order("cust-42", "ord-1", 129.99), Order("cust-42", "ord-2", 15.0))

val putAll = DynamoDBQuery.batchWriteItem(newOrders)(order => put(table, order))

val deleteAll = DynamoDBQuery.batchWriteItem(List("ord-1", "ord-2")) { id =>
  deleteFrom(table)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === id)
}
```
