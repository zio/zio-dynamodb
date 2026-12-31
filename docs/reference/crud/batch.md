---
id: batch
title: "Batch Operations"
---

AWS reference: [`BatchGetItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchGetItem.html),
[`BatchWriteItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html).

`batchGetItem` and `batchWriteItem` mirror those calls: their leftovers are what DynamoDB returned, per table, ready to
send again. The High-Level `batchGet` is the convenience on top: it reads one table, decodes each item, and hands
leftovers back as your own values (see [Batch and the High-Level API](#batch-and-the-high-level-api)).

## Retry behavior

AWS's batch APIs cap out at 100 keys (`BatchGetItem`) / 25 writes (`BatchWriteItem`) per call, counted across
tables. A larger batch isn't sent: it fails with a `DynamoDBError.QueryBuilderError` holding an `InvalidBatch` problem,
together with any other problem in the batch; group larger inputs yourself (e.g. `grouped(25)`). The batch APIs
can also return **unprocessed** items — ones DynamoDB didn't get to (throttling, internal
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
when it runs, before any request is sent. On an individual get, the `.capacity` and `.withRetryPolicy`
methods don't compile (see below); a `GetItem` built directly with those fields set fails the batch the same way.

A get's `.consistency(ConsistencyMode.Strong)` is sent as AWS's per-table `ConsistentRead`, so every
get on a table must ask for the same consistency; gets on one table that differ fail the batch with an
`UnbatchableQuery` problem. `.consistency` set on the whole batch applies to every table it reads, in place of what the
gets asked for. Likewise a table's projections are sent once, so every get on a table must ask for the same
projections, in the same order, and AWS rejects a key listed twice for one table: gets that differ in projections, or
a key added twice to one table, fail the batch with an `UnbatchableQuery` problem (one per repeated key). Nothing is
merged or dropped: each table's keys are sent as added, in that order. A batch write with two writes to one key is left
to DynamoDB, which rejects it (`Failed`), since a put's key can't be told apart from its other attributes without the
table's key schema.

A `batchGetItem` callback returns a plain `getItem`, optionally with `.consistency`; anything else doesn't
compile - a mapped get, another request parameter such as `.capacity`, or a High-Level `get`, whose decoded
result a batch of raw items can't keep.

```scala mdoc:compile-only
import zio.dynamodb._
import zio.dynamodb.ExecuteSyntax.*

def strongReads(personIds: List[String])(implicit interp: Interpreter[zio.Task]): zio.Task[Batch.GetResult] =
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

def getExample(implicit interp: Interpreter[zio.Task]): zio.Task[Batch.GetResult] =
  DynamoDBQuery
    .batchGetItem(personIds)(id => DynamoDBQuery.GetItem("customers", PrimaryKey("customerId" -> id)))
    .withRetryPolicy(RetryPolicy.ExponentialBackoff(maxRetries = 5, initialDelay = 50.millis))
    .execute

def writeExample(implicit interp: Interpreter[zio.Task]): zio.Task[Batch.WriteResult] =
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
  outcome: BatchOutcome[Map[String, Batch.TableGet]] // leftover keys, per table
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
key with no item in the table has no entry. A batch with nothing in it (no keys, or no writes) is `Complete` without
a call to DynamoDB, which rejects an empty batch - so leftovers can be passed back until there are none.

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
final case class WriteResult(outcome: BatchOutcome[Map[String, Chunk[Batch.Write]]])
```

Same three outcomes, same meaning — the leftovers are a table → pending put/delete map. On `Failed`,
`outstanding` writes are not confirmed rather than known to be unwritten: a request that timed out
may still have been applied. Sending a put or delete again leaves the item as the batch meant to write it, which is
what you want unless something else may have written that item since: then a resent put overwrites the newer write,
and a resent delete removes an item that was written again.

A put's leftover is the item as it was sent: an attribute holding an empty set (which DynamoDB can't store) is
left out, so it may not equal the `Item` you built. To find which of your inputs were left over, match on the key: key attributes are never
sets, so they come back unchanged, and a batch can't hold the same key twice.

## Sending leftovers again

The leftovers are `Batch.TableGet` (a table's keys, projection and consistency) and `Batch.Put` /
`Batch.Delete`, so a new batch can be built from them: `resendGets` / `resendWrites` in the `examples`
module's `lowerlevelapi.Batch` do exactly that (see [Examples](../examples.md)). For the High-Level `batchGet`, the
leftovers are your own values: pass them to the same call.

## Batch and the High-Level API

To read models from one table in a batch, use `batchGet(table)(values)(value => key)`, the same shape as
`batchGetItem`. Each value's key is a typed key expression, resolved through the table's codec as with
`get`, so renamed key attributes match; a key that doesn't resolve, or values that share a key, fail the batch when it
runs, with every such key reported. Running it gives a `Batch.DecodedGetResult[K, A]`: each item decoded on its own, as
in a query's `Page`, so one that doesn't decode is a `Left` rather than a failed batch, plus the same
`BatchOutcome`, whose leftovers are your own values - pass them to the same call to resend them. Items come back in no particular order, and a key with no item has none. The batch's
request parameters (`.consistency`, `.withBatchUnprocessedRetryPolicy`, `.withRetryPolicy`, `.capacity`) go on the
result.

```scala mdoc:compile-only
import zio.blocks.schema.{ CompanionOptics, Lens, Schema }
import zio.dynamodb._
import zio.dynamodb.blocks.schema.ddbexpr.dsl.*

case class Customer(id: String, name: String)
object Customer extends CompanionOptics[Customer] {
  given schema: Schema[Customer] = Schema.derived
  val id: Lens[Customer, String] = $(_.id)
}

val customers   = Table[Customer]("customers")
val customerIds = List("c1", "c2", "c3")

def readAll(ids: List[String]): DynamoDBQuery[Customer, Batch.DecodedGetResult[String, Customer]] =
  batchGet(customers)(ids)(id => Customer.id.partitionKey === id)

def describe(result: Batch.DecodedGetResult[String, Customer]): String = {
  val (bad, good) = result.items.partitionMap(identity) // a Left is one item that didn't decode
  result.outcome match {
    case Batch.BatchOutcome.Complete                     => s"${good.size} read, ${bad.size} didn't decode"
    case Batch.BatchOutcome.Incomplete(idsLeft)          => s"${good.size} read; resend ${idsLeft.mkString(", ")}"
    case Batch.BatchOutcome.Failed(cause, idsLeft, _, _) =>
      s"${good.size} read before failing ($cause); ${idsLeft.mkString(", ")} outstanding"
  }
}

val first = readAll(customerIds)
```

A High-Level `get` doesn't compile inside `batchGetItem`, whose items are raw: use `batchGet`, or, for
gets across several tables, Low-Level `getItem`s and decode the raw `Item`s with `Table#decode` on the
same `Table` value you use for `get`, which reuses the table's configured, cached codec. See
[`ZIOBatchStreamingUtils.batchGetItems`](../examples.md) in the `examples` module for a worked Low-Level
example: batching a stream of keys, running each batch with a retry policy, and turning
`Incomplete`/`Failed` into log output rather than a fatal error.

To write models in a batch, use the High-Level `put` / `deleteFrom` as the batch's items. Each write
goes through the table's codec, so renamed fields and key attributes match what `get` reads - a
hand-written `PrimaryKey("orderId" -> ...)` for a renamed key would delete nothing, and DynamoDB
reports that as a success. Only plain writes are accepted: `.where`, `.returning` and `update` don't
compile in a batch, just as with Low-Level `putItem` / `deleteItem` (which still work, and mix with
High-Level writes). A write that fails to encode fails the batch when it runs. The leftovers are stored items
(`Batch.Put` / `Batch.Delete`, with the table's attribute names), ready to send again.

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

val putAll: DynamoDBQuery[Any, Batch.WriteResult] =
  DynamoDBQuery.batchWriteItem(newOrders)(order => put(table, order))

val deleteAll: DynamoDBQuery[Any, Batch.WriteResult] =
  DynamoDBQuery.batchWriteItem(List("ord-1", "ord-2")) { id =>
    deleteFrom(table)(Order.customerId.partitionKey === "cust-42" && Order.orderId.sortKey === id)
  }
```
